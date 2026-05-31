"""
Configuration module for the notification system.

This module uses Pydantic BaseSettings to load environment variables.
All database URLs, API keys, and service configs are loaded from .env file.
This approach keeps sensitive data out of code and makes deployment flexible.
"""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """
    Application settings loaded from environment variables.
    
    Attributes:
        database_url: PostgreSQL connection string with async driver
        redis_url: Redis connection string
        kafka_bootstrap_servers: Kafka broker addresses
        secret_key: JWT secret for authentication
        debug: Debug mode flag
        environment: Deployment environment (development/production)
    """
    
    # Database
    database_url: str = "postgresql+asyncpg://notification_user:notification_password@localhost:5432/notification_db"
    
    # Redis
    redis_url: str = "redis://localhost:6379/0"
    
    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    
    # Security
    secret_key: str = "your_secret_key_here_change_in_production"
    
    # Application
    debug: bool = True
    environment: str = "development"
    
    class Config:
        """Pydantic config to load from .env file"""
        env_file = ".env"
        case_sensitive = False


# Create global settings instance
settings = Settings()
