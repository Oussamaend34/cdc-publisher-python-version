
import json
import logging
from typing import Dict, Any, List
import psycopg
from datetime import datetime, timezone
from cdc_publisher.services.schema_evolver import SchemaEvolver

logger = logging.getLogger(__name__)

class PostgresApplier:
    def __init__(self, schema_evolver: SchemaEvolver):
        self._schema_evolver = schema_evolver

    def apply_change(self, conn: psycopg.Connection, event: Dict[str, Any]):
        """
        Applies a single CDC event to the target database.
        Handles Schema Evolution and Data Consistency (Optimistic Locking).
        """
        event_id = event['event_id']
        
        # 1. Idempotency Check
        # Try to insert into cdc_applied_event.
        # If it already exists, we skip applying.
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO cdc_applied_event (event_id, applied_at_utc)
                VALUES (%s, NOW())
                ON CONFLICT (event_id) DO NOTHING
            """, (event_id,))
            
            # Check if row was inserted (rowcount will be 0 if conflict)
            if cur.rowcount == 0:
                logger.debug(f"Event {event_id} already applied. Skipping.")
                return

        table_name = event['table_name']
        op = event['op']
        
        # Parse JSON payloads
        # We assume they are strings in the DB, so we parse them.
        # If psycopg returns dict (jsonb), we use as is.
        pk = event['pk_json']
        if isinstance(pk, str):
            try:
                pk = json.loads(pk)
            except json.JSONDecodeError as e:
                raise ValueError(f"Event {event_id}: Invalid JSON for pk_json: {pk}") from e
            
        row = event['row_json']
        if isinstance(row, str) and row:
            try:
                row = json.loads(row)
            except json.JSONDecodeError as e:
                raise ValueError(f"Event {event_id}: Invalid JSON for row_json: {row}") from e

        # Check if PK is empty/None
        if not pk:
            raise ValueError(f"Event {event_id}: Primary Key is empty.")

        # For Deletes, row might be null (or contain just PK). 
        # But for Tombstones, we might want to capture what we can?
        # Typically we just need PK for delete.
        
        # 1. Evolve Schema
        # We need the full row structure to evolve schema.
        # For 'D', we might not have new columns, so we skip evolution?
        # Or we ensure PK columns exist.
        if op in ('I', 'U') and row:
             self._schema_evolver.ensure_table_structure(conn, table_name, {**pk, **row}, pk_data=pk)
        elif op == 'D':
             # Ensure table exists at least with PKs
             self._schema_evolver.ensure_table_structure(conn, table_name, pk, pk_data=pk)

        # 2. Apply Data
        if op in ('I', 'U'):
            self._apply_upsert(conn, table_name, pk, row, event_id)
        elif op == 'D':
            self._apply_delete(conn, table_name, pk, row, event_id)


    def _apply_upsert(self, conn: psycopg.Connection, table_name: str, pk: Dict[str, Any], row: Dict[str, Any], event_id: int):
        merged_data = {**pk, **row}
        
        # Filter out audit columns from data to avoid duplicates
        audit_cols_names = {"is_deleted", "updated_at_utc", "last_event_id", "deleted_at_utc"}
        data_cols = [k for k in merged_data.keys() if k not in audit_cols_names]
        
        audit_cols = ["is_deleted", "updated_at_utc", "last_event_id"]
        
        all_cols = data_cols + audit_cols
        placeholders = ["%s"] * len(all_cols)
        
        values = [merged_data[k] for k in data_cols]
        values.append(False) # is_deleted
        values.append(datetime.now(timezone.utc)) # updated_at_utc
        values.append(event_id) # last_event_id
        
        # Construct ON CONFLICT logic
        pk_cols = list(pk.keys())
        pk_conflict = ", ".join([f'"{c}"' for c in pk_cols])
        
        # SET clause for UPDATE
        set_clauses = [f'"{c}" = EXCLUDED."{c}"' for c in data_cols]
        set_clauses.append('is_deleted = EXCLUDED.is_deleted')
        set_clauses.append('updated_at_utc = EXCLUDED.updated_at_utc')
        set_clauses.append('last_event_id = EXCLUDED.last_event_id')
        
        # Optimistic Locking WHERE clause
        where_clause = f'"{table_name}"."last_event_id" IS NULL OR "{table_name}"."last_event_id" < EXCLUDED."last_event_id"'
        
        sql = f"""
            INSERT INTO "{table_name}" ({", ".join([f'"{c}"' for c in all_cols])})
            VALUES ({", ".join(placeholders)})
            ON CONFLICT ({pk_conflict})
            DO UPDATE SET
            {", ".join(set_clauses)}
            WHERE {where_clause}
        """
        
        with conn.cursor() as cur:
            cur.execute(sql, values)

    def _apply_delete(self, conn: psycopg.Connection, table_name: str, pk: Dict[str, Any], row: Dict[str, Any], event_id: int):
        # Tombstone Upsert
        merged_data = pk.copy()
        
        audit_cols_names = {"is_deleted", "updated_at_utc", "last_event_id", "deleted_at_utc"}
        data_cols = [k for k in merged_data.keys() if k not in audit_cols_names]
        
        audit_cols = ["is_deleted", "deleted_at_utc", "updated_at_utc", "last_event_id"]
        
        all_cols = data_cols + audit_cols
        placeholders = ["%s"] * len(all_cols)
        
        values = [merged_data[k] for k in data_cols]
        values.append(True) # is_deleted
        values.append(datetime.now(timezone.utc)) # deleted_at_utc
        values.append(datetime.now(timezone.utc)) # updated_at_utc
        values.append(event_id) # last_event_id
        
        pk_cols = list(pk.keys())
        pk_conflict = ", ".join([f'"{c}"' for c in pk_cols])
        
        where_clause = f'"{table_name}"."last_event_id" IS NULL OR "{table_name}"."last_event_id" < EXCLUDED."last_event_id"'

        sql = f"""
            INSERT INTO "{table_name}" ({", ".join([f'"{c}"' for c in all_cols])})
            VALUES ({", ".join(placeholders)})
            ON CONFLICT ({pk_conflict}) 
            DO UPDATE SET
            is_deleted = EXCLUDED.is_deleted,
            deleted_at_utc = EXCLUDED.deleted_at_utc,
            updated_at_utc = EXCLUDED.updated_at_utc,
            last_event_id = EXCLUDED.last_event_id
            WHERE {where_clause}
        """
        
        with conn.cursor() as cur:
            cur.execute(sql, values)
