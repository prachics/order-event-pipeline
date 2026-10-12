"""Connection settings. One database per service, on one Postgres server locally."""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict

SERVICES = ("orders", "inventory", "payments")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    postgres_url: str = "postgresql://orderflow:orderflow_dev_password@localhost:5434"
    kafka_bootstrap: str = "localhost:19092"
    connect_url: str = "http://localhost:8083"

    def database_url(self, service: str) -> str:
        return f"{self.postgres_url}/{service}"


def get_settings() -> Settings:
    return Settings()
