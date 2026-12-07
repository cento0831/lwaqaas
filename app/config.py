"""Application configuration loaded from environment variables."""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings for LWAQAAS, mapped from environment or `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    airnow_api_key: SecretStr = Field(default=SecretStr(""))
    usgs_api_key: SecretStr = Field(default=SecretStr(""))
    target_zip_code: str = Field(default="19104", min_length=5, max_length=10)
    airnow_distance_miles: int = Field(default=25, ge=1, le=250)
    usgs_monitoring_location_id: str = Field(default="USGS-01474500")
    database_path: str = Field(default="lwaqaas.db")
    poll_interval_minutes: int = Field(default=15, ge=1)
    cache_ttl_seconds: int = Field(default=300, ge=0)
    anomaly_z_threshold: float = Field(default=2.5, gt=0.0)
    anomaly_aqi_threshold: int = Field(default=100, ge=0)
    anomaly_dedup_minutes: int = Field(default=60, ge=0)
    http_timeout_seconds: float = Field(default=10.0, gt=0.0)
    http_max_retries: int = Field(default=3, ge=1)
    http_backoff_base_seconds: float = Field(default=0.5, ge=0.0)

    @field_validator("target_zip_code", "usgs_monitoring_location_id", "database_path")
    @classmethod
    def _validate_non_blank_strings(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Configuration value must not be blank.")
        return cleaned


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached singleton `Settings` instance."""
    return Settings()
