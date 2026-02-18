from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    # Database Configuration
    # Source (SQL Server)
    # Java default: jdbc:sqlserver://localhost:1433;databaseName=jaffle_shop
    source_db_conn_str: str = Field(
        "DRIVER={ODBC Driver 18 for SQL Server};SERVER=sqlserver.0ussama.dev,1433;DATABASE=jaffle_shop;UID=sa;PWD=StrongP@ssw0rd123!;Encrypt=no",
        description="ODBC connection string for SQL Server Source"
    )
    
    # Target (PostgreSQL)
    # Java default: jdbc:postgresql://localhost:5432/jaffle_shop
    target_db_url: str = Field(
        "postgresql://admin:secure_password_change_me@postgres.0ussama.dev:5432/jaffle_shop",
        description="Libpq connection string for PostgreSQL Target"
    )
    
    # Application Configuration
    batch_size: int = Field(100, alias="CDC_BATCH_SIZE") # Java default is 10
    poll_interval_ms: int = Field(500, alias="CDC_POLL_INTERVAL_MS") # Java default is 500
    
    # Retry & Backoff Configuration
    max_attempts: int = Field(10, alias="CDC_MAX_ATTEMPTS")
    backoff_base_seconds: int = Field(5, alias="CDC_BACKOFF_BASE_SECONDS")
    backoff_max_seconds: int = Field(600, alias="CDC_BACKOFF_MAX_SECONDS")
    
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

settings = Settings()
