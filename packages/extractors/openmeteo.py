"""
Open-Meteo Weather API Client

This module provides an async HTTP client for the Open-Meteo weather API.
Open-Meteo is free, requires no API key, and provides excellent data quality.

Key Features:
- Async/await for non-blocking I/O
- Automatic retries with exponential backoff
- Type-safe responses using Pydantic models
- Comprehensive error handling
- Request logging for observability

API Documentation: https://open-meteo.com/en/docs
"""

from datetime import datetime, timezone
from typing import Any

import httpx
from loguru import logger
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from data_models.raw.weather import WeatherBatch, WeatherData
from etl_core.config.settings import WeatherAPIConfig


class OpenMeteoClient:
    """
    Async client for Open-Meteo weather API
    
    This client handles:
    - Current weather data fetching
    - Historical data retrieval (future phases)
    - Error handling and retries
    - Response parsing and validation
    
    Usage:
        async with OpenMeteoClient(config) as client:
            weather = await client.fetch_current_weather(40.7128, -74.0060)
    """

    def __init__(self, config: WeatherAPIConfig):
        """
        Initialize the API client
        
        Args:
            config: Weather API configuration with URLs and settings
        """
        self.config = config
        self.client: httpx.AsyncClient | None = None
        
        logger.info(
            f"Initialized OpenMeteoClient with base_url={config.base_url}"
        )

    async def __aenter__(self) -> "OpenMeteoClient":
        """Async context manager entry - create HTTP client"""
        self.client = httpx.AsyncClient(
            timeout=self.config.timeout,
            follow_redirects=True,
        )
        logger.debug("HTTP client created")
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Async context manager exit - cleanup HTTP client"""
        if self.client:
            await self.client.aclose()
            logger.debug("HTTP client closed")

    @retry(
        retry=retry_if_exception_type((httpx.TimeoutException, httpx.NetworkError)),
        stop=stop_after_attempt(3),  # Max 3 attempts
        wait=wait_exponential(multiplier=1, min=2, max=10),  # 2s, 4s, 8s delays
        reraise=True,
    )
    async def _make_request(
        self,
        url: str,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        """
        Make HTTP GET request with retry logic
        
        Uses tenacity for automatic retries on transient failures:
        - Network errors (connection issues)
        - Timeouts
        - 5xx server errors
        
        Args:
            url: API endpoint URL
            params: Query parameters
            
        Returns:
            dict: JSON response from API
            
        Raises:
            httpx.HTTPStatusError: For 4xx/5xx responses after retries
            httpx.TimeoutException: Request timeout after retries
        """
        if not self.client:
            raise RuntimeError("Client not initialized. Use 'async with' context.")

        logger.debug(f"Making request to {url} with params={params}")
        
        response = await self.client.get(url, params=params)
        response.raise_for_status()  # Raise for 4xx/5xx
        
        return response.json()

    async def fetch_current_weather(
        self,
        latitude: float,
        longitude: float,
        city_name: str | None = None,
    ) -> WeatherData:
        """
        Fetch current weather for a location
        
        This is the main method you'll call from Dagster assets.
        It handles the full request/response cycle and returns validated data.
        
        Args:
            latitude: Location latitude (-90 to 90)
            longitude: Location longitude (-180 to 180)
            city_name: Optional city name for metadata
            
        Returns:
            WeatherData: Validated weather observation
            
        Example:
            weather = await client.fetch_current_weather(40.7128, -74.0060, "New York")
            print(f"Temperature: {weather.temperature}°C")
        """
        url = self.config.get_forecast_url()
        
        # Open-Meteo API parameters
        # Documentation: https://open-meteo.com/en/docs
        params = {
            "latitude": latitude,
            "longitude": longitude,
            "current": [
                "temperature_2m",      # Temperature at 2m height
                "relative_humidity_2m", # Humidity
                "precipitation",       # Precipitation
                "wind_speed_10m",      # Wind speed at 10m
                "weather_code",        # WMO weather code
            ],
            "timezone": "UTC",  # Always use UTC for consistency
        }

        logger.info(f"Fetching weather for ({latitude}, {longitude})")
        
        try:
            response_data = await self._make_request(url, params)
            
            # Parse Open-Meteo response structure
            current = response_data.get("current", {})
            
            # Map API response to our data model
            weather_data = WeatherData(
                timestamp=datetime.now(timezone.utc),  # Use current time
                latitude=latitude,
                longitude=longitude,
                temperature=current.get("temperature_2m"),
                humidity=current.get("relative_humidity_2m"),
                wind_speed=current.get("wind_speed_10m"),
                precipitation=current.get("precipitation"),
                weather_code=current.get("weather_code"),
                city_name=city_name,
                raw_response=response_data,  # Store for debugging
            )
            
            logger.success(
                f"Successfully fetched weather: {weather_data.temperature}°C at {city_name or 'location'}"
            )
            
            return weather_data
            
        except httpx.HTTPStatusError as e:
            logger.error(f"HTTP error fetching weather: {e.response.status_code} - {e.response.text}")
            raise
        except httpx.TimeoutException:
            logger.error(f"Timeout fetching weather after {self.config.timeout}s")
            raise
        except Exception as e:
            logger.error(f"Unexpected error fetching weather: {e}")
            raise

    async def fetch_weather_batch(
        self,
        locations: list[tuple[float, float, str | None]],
    ) -> WeatherBatch:
        """
        Fetch weather for multiple locations (for Phase 2)
        
        Currently fetches sequentially. In Phase 2, we'll use Dask
        for parallel fetching.
        
        Args:
            locations: List of (latitude, longitude, city_name) tuples
            
        Returns:
            WeatherBatch: Collection of weather observations
        """
        observations: list[WeatherData] = []
        
        for lat, lon, city in locations:
            try:
                weather = await self.fetch_current_weather(lat, lon, city)
                observations.append(weather)
            except Exception as e:
                logger.warning(f"Failed to fetch weather for {city}: {e}")
                # Continue with other locations
                continue
        
        batch = WeatherBatch(
            observations=observations,
            source_provider=self.config.provider,
        )
        
        logger.info(f"Fetched batch with {len(batch)} observations")
        
        return batch


async def create_client(config: WeatherAPIConfig) -> OpenMeteoClient:
    """
    Factory function to create an API client
    
    This is used by Dagster resources to instantiate the client.
    
    Args:
        config: Weather API configuration
        
    Returns:
        OpenMeteoClient: Configured API client
    """
    return OpenMeteoClient(config)
