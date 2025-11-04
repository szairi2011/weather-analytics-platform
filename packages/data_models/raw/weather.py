"""
Weather Data Models - Raw Layer

These Pydantic models define the structure of data coming from weather APIs.
They provide:
- Type validation: Automatic checking of data types
- Data parsing: Converting API responses to Python objects
- Documentation: Self-documenting schemas

The raw layer represents data "as-is" from the source without transformation.
"""

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, field_validator


class WeatherData(BaseModel):
    """
    Raw weather observation from API
    
    This model matches the Open-Meteo API response structure.
    For other providers, create additional models (e.g., OpenWeatherData).
    
    Attributes:
        timestamp: When the observation was recorded
        latitude: Location latitude
        longitude: Location longitude
        temperature: Temperature in Celsius
        humidity: Relative humidity percentage
        wind_speed: Wind speed in km/h
        precipitation: Precipitation in mm
        weather_code: WMO weather code
        city_name: Optional city name for reference
    """

    # Temporal information
    timestamp: datetime = Field(
        description="Observation timestamp (UTC)",
    )

    # Location
    latitude: float = Field(
        description="Latitude in decimal degrees",
        ge=-90.0,
        le=90.0,
    )

    longitude: float = Field(
        description="Longitude in decimal degrees",
        ge=-180.0,
        le=180.0,
    )

    # Weather metrics
    temperature: float = Field(
        description="Temperature in Celsius",
        ge=-100.0,  # Reasonable bounds
        le=60.0,
    )

    humidity: float | None = Field(
        default=None,
        description="Relative humidity (0-100%)",
        ge=0.0,
        le=100.0,
    )

    wind_speed: float | None = Field(
        default=None,
        description="Wind speed in km/h",
        ge=0.0,
    )

    precipitation: float | None = Field(
        default=None,
        description="Precipitation in mm",
        ge=0.0,
    )

    weather_code: int | None = Field(
        default=None,
        description="WMO weather code (0-99)",
    )

    # Metadata
    city_name: str | None = Field(
        default=None,
        description="City name for human reference",
    )

    # Raw API response (for debugging/auditing)
    raw_response: dict[str, Any] | None = Field(
        default=None,
        description="Original API response for auditing",
        exclude=True,  # Don't include in Parquet files
    )

    @field_validator("timestamp", mode="before")
    @classmethod
    def parse_timestamp(cls, value: Any) -> datetime:
        """
        Parse timestamp from various formats
        
        Open-Meteo returns ISO format strings, but this validator
        handles multiple input types for flexibility.
        """
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(value)
        raise ValueError(f"Cannot parse timestamp from {type(value)}")

    def to_dict_for_storage(self) -> dict[str, Any]:
        """
        Convert to dictionary optimized for Parquet storage
        
        Excludes raw_response and formats data for efficient storage.
        """
        return self.model_dump(
            exclude={"raw_response"},
            mode="json",  # JSON-serializable types
        )

    class Config:
        # Allow extra fields from API (forward compatibility)
        extra = "ignore"
        # Use timezone-aware datetimes
        json_encoders = {datetime: lambda v: v.isoformat()}


class WeatherBatch(BaseModel):
    """
    Collection of weather observations
    
    Used when fetching data for multiple locations or time periods.
    Useful for batch operations and metadata tracking.
    """

    observations: list[WeatherData] = Field(
        description="List of weather observations",
    )

    fetch_timestamp: datetime = Field(
        default_factory=datetime.utcnow,
        description="When this batch was fetched",
    )

    source_provider: str = Field(
        description="API provider (openmeteo, openweather, etc.)",
    )

    def __len__(self) -> int:
        """Number of observations in batch"""
        return len(self.observations)

    def is_empty(self) -> bool:
        """Check if batch contains any observations"""
        return len(self.observations) == 0
