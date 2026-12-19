"""Centralized environment-based configuration for the Crypto Data Platform."""

from functools import lru_cache
from typing import Literal
from urllib.parse import quote_plus

from pydantic import computed_field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Reads all secrets and runtime config from .env or environment variables."""

    # PostgreSQL (no hardcoded passwords — always set in .env or environment)
    POSTGRES_USER: str = ""
    POSTGRES_PASSWORD: str = ""
    POSTGRES_HOST: str = "localhost"
    POSTGRES_PORT: int = 5432
    POSTGRES_DB: str = "data_platform"
    POSTGRES_SSLMODE: Literal["disable", "allow", "prefer", "require", "verify-ca", "verify-full"] = "disable"
    POSTGRES_POOL_MIN: int = 1
    POSTGRES_POOL_MAX: int = 10
    DATABASE_URL_OVERRIDE: str | None = None

    # Kafka
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC_CRYPTO: str = "crypto-events"
    KAFKA_TOPIC_DLQ: str = "crypto-events-dlq"
    KAFKA_CONSUMER_GROUP: str = "crypto-group-v2"

    # Redis & Rate Limiting
    REDIS_URL: str | None = None
    CACHE_TTL_SECONDS: int = 30
    RATE_LIMIT_PER_MINUTE: int = 120

    # JWT Auth (always override JWT_SECRET_KEY in .env for production!)
    JWT_SECRET_KEY: str = "dev-only-override-in-env"
    JWT_EXPIRE_MINUTES: int = 60

    # External API
    CRYPTO_API_URL: str = "https://api.coingecko.com/api/v3"
    COINS: list[str] = ["bitcoin", "ethereum", "solana", "dogecoin", "ripple"]

    # App settings
    LOG_LEVEL: str = "INFO"
    ENVIRONMENT: Literal["development", "staging", "production"] = "development"

    @computed_field
    @property
    def POSTGRES_URL(self) -> str:
        if self.DATABASE_URL_OVERRIDE:
            return self.DATABASE_URL_OVERRIDE
        user = quote_plus(self.POSTGRES_USER)
        password = quote_plus(self.POSTGRES_PASSWORD)
        return (
            f"postgresql://{user}:{password}"
            f"@{self.POSTGRES_HOST}:{self.POSTGRES_PORT}"
            f"/{self.POSTGRES_DB}?sslmode={self.POSTGRES_SSLMODE}"
        )

    @computed_field
    @property
    def JDBC_POSTGRES_URL(self) -> str:
        return (
            f"jdbc:postgresql://{self.POSTGRES_HOST}:{self.POSTGRES_PORT}"
            f"/{self.POSTGRES_DB}?sslmode={self.POSTGRES_SSLMODE}"
        )

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache()
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
