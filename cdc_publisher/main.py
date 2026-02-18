
import time
import logging
import typer
from cdc_publisher.config import settings
from cdc_publisher.database import Database
from cdc_publisher.repository.outbox_repository import OutboxRepository
from cdc_publisher.services.schema_evolver import SchemaEvolver
from cdc_publisher.services.postgres_applier import PostgresApplier

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("cdc_publisher")

app = typer.Typer()

@app.command()
def start():
    """
    Starts the CDC Publisher worker.
    Runs an infinite loop fetching and applying events.
    """
    logger.info("Starting CDC Publisher Worker...")
    
    db = Database()
    repo = OutboxRepository(db)
    evolver = SchemaEvolver(db)
    applier = PostgresApplier(evolver)
    
    # 0. Ensure cdc_applied_event table exists
    with db.get_target_connection() as conn:
        evolver.ensure_cdc_applied_event_table(conn)
        conn.commit()
        logger.info("Ensured cdc_applied_event table exists")
    
    while True:
        try:
            # We manage transactions manually for 2-phase-like commit
            # 1. Source Transaction (Fetch & Delete)
            # 2. Target Transaction (Apply)
            
            # Note: We need to hold the locks on Source rows until we delete them.
            # So Source Tx must stay open while we write to Target.
            
            processed_count = 0
            
            with db.get_source_connection() as source_conn:
                # 1. Fetch Batch
                events = repo.fetch_events(source_conn, settings.batch_size)
                
                if not events:
                    # No events, sleep and continue
                    # We can close source_conn immediately (managed by context)
                    pass
                else:
                    logger.info(f"Fetched {len(events)} events")
                    
                    processed_count = len(events)
                    success_event_ids = []
                    
                    # 2. Apply to Target
                    with db.get_target_connection() as target_conn:
                        for event in events:
                            try:
                                applier.apply_change(target_conn, event)
                                success_event_ids.append(event['event_id'])
                            except Exception as e:
                                error_msg = str(e)
                                logger.error(f"Failed to apply event {event['event_id']}: {error_msg}")
                                # Handle Failure (Poison Pill / Retry)
                                # We use the *source_conn* to update the event status
                                try:
                                    repo.record_failure(source_conn, event['event_id'], event.get('attempts', 0) or 0, error_msg)
                                    logger.info(f"Recorded failure for event {event['event_id']}")
                                except Exception as record_exc:
                                    logger.error(f"Failed to record failure for event {event['event_id']}: {record_exc}")

                        if success_event_ids:
                            target_conn.commit()
                            logger.info(f"Committed target transaction for {len(success_event_ids)} events")
                        else:
                            target_conn.rollback() # Nothing to commit
                            
                    # 3. Delete from Source (Only success ones)
                    if success_event_ids:
                        repo.delete_events(source_conn, success_event_ids)
                        logger.info(f"Deleted {len(success_event_ids)} processed events from source")
                    
                    # 4. Commit Source (Deletes/Locks & Status Updates)
                    source_conn.commit()
                    logger.info("Committed source transaction")

            if processed_count == 0:
                time.sleep(settings.poll_interval_ms / 1000.0)
                
                
        except Exception as e:
            logger.error(f"Worker loop error: {e}")
            # If transaction failed, local cache of created tables might be invalid (rolled back)
            evolver.clear_cache()
            time.sleep(1) # Backoff on error


if __name__ == "__main__":
    typer.run(start)

