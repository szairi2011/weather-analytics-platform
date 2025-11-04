"""
Application Settings - Type-Safe Configuration Management

This module uses Pydantic Settings for environment-driven configuration.
Settings are loaded from environment variables with sensible defaults.

Key Benefits:
- Type safety: Automatic validation and type conversion
- Environment-driven: 12-factor app compliance
- Easy testing: Override settings in tests
- Swappable providers: Change APIs without code changes

Usage:
    from etl_core.config.settings import get_settings
    
    settings = get_settings()
    print(settings.weather_api.base_url)
"""

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class WeatherAPIConfig(BaseSettings):
    """
    Weather API Configuration
    
    Supports multiple providers: openmeteo, openweather, noaa
    Switch providers by changing WEATHER_API_PROVIDER environment variable.
    """

    model_config = SettingsConfigDict(env_prefix="WEATHER_API_", case_sensitive=False)

    # Provider selection - change this to swap APIs
    provider: Literal["openmeteo", "openweather", "noaa"] = Field(
        default="openmeteo",
        description="Weather API provider to use",
    )

    # API endpoints (configurable per provider)
    base_url: str = Field(
        default="https://api.open-meteo.com/v1",
        description="Base URL for the weather API",
    )

    archive_url: str = Field(
        default="https://archive-api.open-meteo.com/v1",
        description="Archive API URL for historical data",
    )

    # Authentication (optional, some APIs don't require keys)
    api_key: str | None = Field(
        default=None,
        description="API key for authenticated requests (if required)",
    )

    # Request configuration
    timeout: int = Field(
        default=30,
        description="HTTP request timeout in seconds",
        ge=1,
        le=300,
    )

    max_retries: int = Field(
        default=3,
        description="Maximum number of retry attempts for failed requests",
        ge=0,
        le=10,
    )

    # Default location (for single-city Phase 1)
    default_latitude: float = Field(
        default=40.7128,  # New York City
        description="Default latitude for weather queries",
    )

    default_longitude: float = Field(
        default=-74.0060,  # New York City
        description="Default longitude for weather queries",
    )

    def get_forecast_url(self) -> str:
        """Get the appropriate forecast endpoint based on provider"""
        if self.provider == "openmeteo":
            return f"{self.base_url}/forecast"
        elif self.provider == "openweather":
            return f"{self.base_url}/weather"
        else:
            return self.base_url


class StorageConfig(BaseSettings):
    """
    Storage Configuration
    
    Defines where data is persisted:
    - Parquet: Raw and processed data files
    - DuckDB: Analytical warehouse
    """

    model_config = SettingsConfigDict(env_prefix="STORAGE_", case_sensitive=False)

    # Parquet storage paths
    parquet_base_path: Path = Field(
        default=Path("./data/raw"),
        description="Base directory for raw Parquet files",
    )

    staging_path: Path = Field(
        default=Path("./data/staging"),
        description="Directory for cleaned/validated Parquet files",
    )

    marts_path: Path = Field(
        default=Path("./data/marts"),
        description="Directory for analytical Parquet files",
    )

    # DuckDB warehouse
    duckdb_path: Path = Field(
        default=Path("./data/warehouse/analytics.duckdb"),
        description="Path to DuckDB database file",
    )

    # Partitioning strategy
    partition_by_date: bool = Field(
        default=True,
        description="Enable date-based partitioning for Parquet files",
    )

    partition_format: str = Field(
        default="year=%Y/month=%m/day=%d",
        description="Partition directory structure (strftime format)",
    )

    def ensure_directories(self) -> None:
        """Create storage directories if they don't exist"""
        for path in [
            self.parquet_base_path,
            self.staging_path,
            self.marts_path,
            self.duckdb_path.parent,
        ]:
            path.mkdir(parents=True, exist_ok=True)


class DagsterConfig(BaseSettings):
    """
    Dagster Orchestration Configuration
    
    Controls scheduling and execution behavior.
    """

    model_config = SettingsConfigDict(env_prefix="DAGSTER_", case_sensitive=False)

    # Scheduling
    schedule_interval: str = Field(
        default="0 */6 * * *",  # Every 6 hours
        description="Cron expression for scheduled runs",
    )

    enable_sensors: bool = Field(
        default=True,
        description="Enable Dagster sensors for event-driven triggers",
    )

    # Execution
    max_concurrent_runs: int = Field(
        default=1,
        description="Maximum number of concurrent pipeline runs",
        ge=1,
    )

    # Observability
    log_level: str = Field(
        default="INFO",
        description="Logging level (DEBUG, INFO, WARNING, ERROR)",
    )

    enable_asset_checks: bool = Field(
        default=True,
        description="Enable data quality checks on assets",
    )


class Settings(BaseSettings):
    """
    Root Settings Object
    
    Aggregates all configuration sections.
    Use get_settings() to access a cached singleton instance.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",  # Ignore extra env vars not defined in model
    )

    # Configuration sections
    weather_api: WeatherAPIConfig = Field(default_factory=WeatherAPIConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    dagster: DagsterConfig = Field(default_factory=DagsterConfig)

    # Application metadata
    app_name: str = Field(
        default="Weather Analytics Platform",
        description="Application name",
    )

    environment: Literal["development", "staging", "production"] = Field(
        default="development",
        description="Deployment environment",
    )
    
    # Development settings (optional)
    log_level: str = Field(
        default="INFO",
        description="Application log level (DEBUG, INFO, WARNING, ERROR)",
    )
    
    pythonpath: str | None = Field(
        default=None,
        description="Python path for module imports (development)",
    )
    
    # Deployment settings (Phase 1+)
    dagster_webserver_host: str = Field(
        default="0.0.0.0",
        description="Dagster webserver host",
    )
    
    dagster_webserver_port: int = Field(
        default=3000,
        description="Dagster webserver port",
    )
    
    evidence_port: int = Field(
        default=8080,
        description="Evidence BI server port",
    )

    def initialize(self) -> None:
        """Initialize application (create directories, validate config)"""
        self.storage.ensure_directories()


@lru_cache
def get_settings() -> Settings:
    """
    Get cached settings instance.
    
    Uses @lru_cache to ensure settings are loaded only once.
    Call this function to access configuration throughout the application.
    
    Returns:
        Settings: Configured settings object
        
    Example:
        >>> settings = get_settings()
        >>> print(settings.weather_api.provider)
        'openmeteo'
    """
    settings = Settings()
    settings.initialize()
    return settings
