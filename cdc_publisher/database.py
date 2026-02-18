
import psycopg
import pyodbc 
from psycopg.rows import dict_row
from contextlib import contextmanager
from typing import Generator
from cdc_publisher.config import settings

class Database:
    def __init__(self):
        self._source_conn_str = settings.source_db_conn_str
        self._target_conn_str = settings.target_db_url

    @contextmanager
    def get_source_connection(self) -> Generator[pyodbc.Connection, None, None]:
        """
        Yields a connection to the SOURCE database (SQL Server).
        """
        # autocommit=True is often safer for some ODBC drivers if managing explicit transactions,
        # but here we want pyodbc generic behavior (autocommit=False by default)
        conn = pyodbc.connect(self._source_conn_str, autocommit=False)
        try:
            yield conn
        except Exception:
            conn.rollback()
            raise
        # Commit is handled by the caller or context manager if no exception

    @contextmanager
    def get_target_connection(self) -> Generator[psycopg.Connection, None, None]:
        """Yields a connection to the TARGET database."""
        with psycopg.connect(self._target_conn_str, row_factory=dict_row, autocommit=False) as conn:
            try:
                yield conn
            except Exception:
                conn.rollback()
                raise
