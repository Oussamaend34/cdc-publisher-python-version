
import re
import uuid
import logging
from typing import Any, Dict, Set
import psycopg
from cdc_publisher.database import Database

logger = logging.getLogger(__name__)

class SchemaEvolver:
    def __init__(self, db: Database):
        self._db = db
        # Cache: table_name -> set of column names
        self._known_tables: Dict[str, Set[str]] = {}

    def ensure_cdc_applied_event_table(self, conn: psycopg.Connection):
        """
        Ensures the cdc_applied_event table exists.
        This table tracks which events have been successfully processed.
        """
        sql = """
            CREATE TABLE IF NOT EXISTS cdc_applied_event (
                event_id BIGINT PRIMARY KEY,
                applied_at_utc TIMESTAMPTZ DEFAULT NOW()
            )
        """
        with conn.cursor() as cur:
            cur.execute(sql)


    def clear_cache(self):
        """Clears the internal table schema cache."""
        self._known_tables.clear()

    def ensure_table_structure(self, conn: psycopg.Connection, table_name: str, row_data: Dict[str, Any], pk_data: Dict[str, Any] = None):
        """
        Ensures that the table exists and has all columns present in row_data.
        Uses pk_data to define the Primary Key if creating the table.
        Adds 'last_event_id' and audit columns if creating the table.
        """
        if table_name not in self._known_tables:
            self._load_table_schema(conn, table_name)

        # 1. Check if table exists (if not in cache and not found in DB)
        if table_name not in self._known_tables:
            self._create_table(conn, table_name, row_data, pk_data)
            return

        # 2. Check for missing columns
        existing_columns = self._known_tables[table_name]
        for col_name, value in row_data.items():
            if col_name not in existing_columns:
                self._add_column(conn, table_name, col_name, value)

    def _load_table_schema(self, conn: psycopg.Connection, table_name: str):
        """Loads column names for a table into cache."""
        with conn.cursor() as cur:
            cur.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name = %s
            """, (table_name,))
            rows = cur.fetchall()
            
        if rows:
            self._known_tables[table_name] = {row['column_name'] for row in rows}

    def _create_table(self, conn: psycopg.Connection, table_name: str, row_data: Dict[str, Any], pk_data: Dict[str, Any] = None):
        """Creates a new table with inferred columns and audit fields."""
        logger.info(f"Creating table {table_name}")
        
        columns_defs = []
        pk_columns = list(pk_data.keys()) if pk_data else ['id']
        
        # 1. Define Columns from Row Data
        for col_name, value in row_data.items():
            pg_type = self._infer_type(value)
            columns_defs.append(f'"{col_name}" {pg_type}')
            
        # 2. Standard Audit Columns
        columns_defs.append('"is_deleted" BOOLEAN DEFAULT FALSE')
        columns_defs.append('"deleted_at_utc" TIMESTAMPTZ')
        columns_defs.append('"updated_at_utc" TIMESTAMPTZ')
        columns_defs.append('"last_event_id" BIGINT')
        
        # 3. Primary Key Constraint
        pk_constraint = f', PRIMARY KEY ({", ".join([f"{c}" for c in pk_columns])})'
        
        sql = f'CREATE TABLE IF NOT EXISTS "{table_name}" ({", ".join(columns_defs)}{pk_constraint})'
        
        with conn.cursor() as cur:
            cur.execute(sql)
            
        # Update cache
        # We need to refresh to be sure, or just assume it worked
        self._load_table_schema(conn, table_name)

    def _add_column(self, conn: psycopg.Connection, table_name: str, col_name: str, value: Any):
        """Adds a new column to an existing table."""
        logger.info(f"Adding column {col_name} to {table_name}")
        
        pg_type = self._infer_type(value)
        sql = f'ALTER TABLE "{table_name}" ADD COLUMN IF NOT EXISTS "{col_name}" {pg_type}'
        
        with conn.cursor() as cur:
            cur.execute(sql)
            
        self._known_tables[table_name].add(col_name)

    def _infer_type(self, value: Any) -> str:
        """Infers PostgreSQL type from Python value."""
        if value is None:
            return "TEXT" # Default fallback
            
        if isinstance(value, bool):
            return "BOOLEAN"
        if isinstance(value, int):
            if value.bit_length() > 31:
                return "BIGINT"
            return "INTEGER"
        if isinstance(value, float):
            return "DOUBLE PRECISION"
        if isinstance(value, dict) or isinstance(value, list):
            return "JSONB"
        
        val_str = str(value)
        
        # UUID check
        try:
            uuid.UUID(val_str)
            return "UUID"
        except ValueError:
            pass
            
        # Timestamp check might be expensive with regex for every field, 
        # but useful. For now keeping it simple or using basic regex.
        # ISO-8601 simple check
        if re.match(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}', val_str):
            return "TIMESTAMPTZ"
            
        return "TEXT"
