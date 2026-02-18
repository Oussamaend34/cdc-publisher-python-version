from typing import List, Dict, Any
import pyodbc
from cdc_publisher.database import Database

class OutboxRepository:
    def __init__(self, db: Database):
        self._db = db

    def fetch_events(self, conn: pyodbc.Connection, batch_size: int = 100) -> List[Dict[str, Any]]:
        """
        Fetches the next batch of events from the outbox table.
        Uses SQL Server's WITH (READPAST, UPDLOCK, ROWLOCK) to ensure 
        that multiple workers do not process the same events.
        """
        # SQL Server Syntax:
        # SELECT TOP (N) ... FROM ... WITH (READPAST, UPDLOCK, ROWLOCK) ...
        
        query = """
            SELECT TOP (?)
                event_id, 
                event_time_utc, 
                schema_name, 
                table_name, 
                op, 
                pk_json, 
                row_json,
                attempts
            FROM dbo.outbox_event WITH (READPAST, UPDLOCK, ROWLOCK)
            WHERE status = 0
            AND (next_retry_at_utc IS NULL OR next_retry_at_utc <= GETUTCDATE())
            ORDER BY event_id ASC
        """
        
        with conn.cursor() as cur:
            cur.execute(query, (batch_size,))
            
            # pyodbc rows are tuples primarily. 
            # We need to map them to dict for the rest of the app.
            columns = [column[0] for column in cur.description]
            results = []
            for row in cur.fetchall():
                results.append(dict(zip(columns, row)))
            return results

    def delete_events(self, conn: pyodbc.Connection, event_ids: List[int]):
        """
        Deletes processed events based on their IDs.
        """
        if not event_ids:
            return
            
        # SQL Server DELETE with IN clause
        # pyodbc doesn't support passing a list directly to IN quite like psycopg
        # We need to generate placeholders
        placeholders = ','.join('?' * len(event_ids))
        sql = f"DELETE FROM dbo.outbox_event WHERE event_id IN ({placeholders})"
        
        with conn.cursor() as cur:
            cur.execute(sql, event_ids)

    def record_failure(self, conn: pyodbc.Connection, event_id: int, attempts: int, error_message: str):
        """
        Records a failure for an event, implementing exponential backoff and Poison Pill logic.
        """
        from cdc_publisher.config import settings
        import datetime

        # 1. Truncate error message
        truncated_error = error_message[:1000] if error_message else "Unknown Error"
        
        # 2. Increment attempts (passed value is current, so we increment for next)
        new_attempts = attempts + 1
        
        # 3. Check for Poison Pill
        if new_attempts >= settings.max_attempts:
            # Poison Pill: Mark as Failed (Status 2)
            sql = """
                UPDATE dbo.outbox_event
                SET status = 2,
                    attempts = ?,
                    last_failed_at_utc = GETUTCDATE(),
                    error_message = ?,
                    next_retry_at_utc = NULL
                WHERE event_id = ?
            """
            params = (new_attempts, truncated_error, event_id)
        else:
            # Retry: Calculate Backoff
            # backoff = base * 2^(attempts-1)
            exponent = max(0, new_attempts - 1)
            backoff_seconds = min(
                settings.backoff_max_seconds,
                settings.backoff_base_seconds * (2 ** exponent)
            )
            
            sql = """
                UPDATE dbo.outbox_event
                SET status = 0,
                    attempts = ?,
                    last_failed_at_utc = GETUTCDATE(),
                    error_message = ?,
                    next_retry_at_utc = DATEADD(second, ?, GETUTCDATE())
                WHERE event_id = ?
            """
            params = (new_attempts, truncated_error, backoff_seconds, event_id)
            
        with conn.cursor() as cur:
            cur.execute(sql, params)
