"""
Weather Data Ingestion Assets

This module defines Dagster assets for the weather data pipeline.

DAGSTER ASSETS EXPLAINED:
-------------------------
Assets are the core abstraction in Dagster. Think of them as:
1. Data Products: Each asset represents a dataset or table
2. Dependencies: Assets declare what they depend on (@asset(deps=[...]))
3. Lineage: Dagster automatically tracks the data flow graph
4. Materialization: "Materializing" an asset means creating/updating it

HOW IT WORKS:
-------------
When you click "Materialize" in Dagster UI:
1. Dagster checks dependencies (what needs to run first)
2. Executes assets in correct order
3. Logs metadata (row counts, execution time, file paths)
4. Shows success/failure status
5. Updates lineage graph

OBSERVABILITY:
--------------
Each asset logs metadata visible in Dagster UI:
- MaterializeResult: What was produced
- MetadataValue: Metrics about the data (row count, file size, etc.)
- AssetObservation: Data quality checks

ASSET GRAPH VISUALIZATION:
--------------------------
In Dagster UI, you'll see:
raw_weather_data → weather_warehouse_table
     (Parquet)           (DuckDB)

This visual graph shows your data lineage at a glance.
"""

import asyncio
from datetime import datetime
from pathlib import Path

import pandas as pd
from dagster import AssetExecutionContext, MaterializeResult, MetadataValue, asset
from loguru import logger

from data_models.raw.weather import WeatherData
from etl_core.config.settings import get_settings
from etl_core.storage.duckdb_handler import DuckDBHandler
from etl_core.storage.parquet_handler import ParquetHandler
from extractors.openmeteo import OpenMeteoClient


@asset(
    description="Raw weather data from API → Parquet",
    group_name="ingestion",  # Groups assets in UI
    compute_kind="python",  # Shows Python icon in UI
)
def raw_weather_data(context: AssetExecutionContext) -> MaterializeResult:
    """
    ASSET 1: Fetch weather from API and save to Parquet
    
    This is the entry point of our pipeline. It:
    1. Fetches weather data from Open-Meteo API
    2. Validates data using Pydantic models
    3. Writes to partitioned Parquet files
    4. Returns metadata for Dagster UI
    
    WHAT YOU'LL SEE IN DAGSTER UI:
    - Asset name: "raw_weather_data"
    - Status: Success/Failure
    - Metadata: Row count, file path, execution time
    - Logs: Detailed execution logs with timestamps
    
    TRIGGERING THIS ASSET:
    - Manual: Dagster UI → Assets → raw_weather_data → Materialize
    - Scheduled: Every 6 hours (configured in schedules.py)
    - Sensor: On external events (Phase 2)
    
    Returns:
        MaterializeResult: Metadata about what was produced
    """
    settings = get_settings()
    
    # Log asset execution start
    context.log.info("Starting raw_weather_data asset materialization")
    context.log.info(f"API Provider: {settings.weather_api.provider}")
    context.log.info(f"Target location: ({settings.weather_api.default_latitude}, {settings.weather_api.default_longitude})")
    
    # Initialize clients
    parquet_handler = ParquetHandler(settings.storage)
    
    # Fetch weather data (async operation)
    async def fetch_weather() -> WeatherData:
        """Async function to fetch weather data"""
        async with OpenMeteoClient(settings.weather_api) as client:
            return await client.fetch_current_weather(
                latitude=settings.weather_api.default_latitude,
                longitude=settings.weather_api.default_longitude,
                city_name="New York",  # Phase 1: single city
            )
    
    # Run async operation
    context.log.info("Fetching weather data from API...")
    weather_data = asyncio.run(fetch_weather())
    context.log.info(f"Received weather data: {weather_data.temperature}°C")
    
    # Convert to DataFrame for Parquet storage
    df = pd.DataFrame([weather_data.to_dict_for_storage()])
    
    # Write to Parquet with date partitioning
    partition_date = weather_data.timestamp
    parquet_file = parquet_handler.write_dataframe(
        df=df,
        dataset_name="weather",
        partition_date=partition_date,
    )
    
    context.log.info(f"Successfully wrote data to {parquet_file}")
    
    # Return metadata for Dagster UI
    # This information will be displayed in the "Materialization" tab
    return MaterializeResult(
        metadata={
            # Numeric metadata
            "row_count": MetadataValue.int(len(df)),
            "temperature_celsius": MetadataValue.float(weather_data.temperature),
            
            # Path metadata (clickable in UI)
            "parquet_file": MetadataValue.path(parquet_file),
            
            # Text metadata
            "api_provider": MetadataValue.text(settings.weather_api.provider),
            "location": MetadataValue.text(f"({weather_data.latitude}, {weather_data.longitude})"),
            
            # Timestamp
            "observation_time": MetadataValue.timestamp(weather_data.timestamp.timestamp()),
            
            # Markdown - can include formatted text
            "data_summary": MetadataValue.md(
                f"""
                ### Weather Data Ingestion
                - **Temperature**: {weather_data.temperature}°C
                - **Humidity**: {weather_data.humidity}%
                - **Wind Speed**: {weather_data.wind_speed} km/h
                - **City**: {weather_data.city_name}
                """
            ),
        }
    )


@asset(
    description="Weather data warehouse (DuckDB table)",
    deps=[raw_weather_data],  # ← DEPENDENCY: This runs AFTER raw_weather_data
    group_name="warehouse",
    compute_kind="duckdb",  # Shows DuckDB icon in UI
)
def weather_warehouse_table(context: AssetExecutionContext) -> MaterializeResult:
    """
    ASSET 2: Load Parquet data into DuckDB warehouse
    
    This asset demonstrates:
    1. Asset dependencies (deps=[raw_weather_data])
    2. Loading data from Parquet into DuckDB
    3. Creating analytical tables
    4. Logging table metadata
    
    DEPENDENCY CHAIN:
    When you materialize this asset, Dagster automatically:
    1. Checks if raw_weather_data is up-to-date
    2. Runs raw_weather_data first (if needed)
    3. Then runs this asset
    
    DAGSTER UI SHOWS:
    - Dependency graph: raw_weather_data → weather_warehouse_table
    - Both assets' status and metadata
    - Execution order and timing
    
    QUERYING THE DATA:
    You can now query this table with DuckDB or Evidence:
    ```sql
    SELECT * FROM weather_raw ORDER BY timestamp DESC LIMIT 10
    ```
    
    Returns:
        MaterializeResult: Metadata about the warehouse table
    """
    settings = get_settings()
    
    context.log.info("Starting weather_warehouse_table asset materialization")
    
    # Initialize DuckDB handler
    duckdb_handler = DuckDBHandler(settings.storage)
    
    # Build path to Parquet files (supports partitioned structure)
    parquet_path = settings.storage.parquet_base_path / "weather" / "**/*.parquet"
    
    context.log.info(f"Loading data from {parquet_path}")
    
    # Create table in DuckDB from Parquet files
    # DuckDB can query Parquet directly or materialize into a table
    table_name = "weather_raw"
    duckdb_handler.create_table_from_parquet(
        table_name=table_name,
        parquet_path=str(parquet_path),
        replace=True,  # Phase 1: full reload, Phase 2: incremental
    )
    
    # Get table info for metadata
    table_info = duckdb_handler.get_table_info(table_name)
    
    # Get sample data for preview
    sample_data = duckdb_handler.execute_query(
        f"SELECT * FROM {table_name} ORDER BY timestamp DESC LIMIT 5"
    )
    
    # Calculate aggregations for observability
    stats_query = f"""
        SELECT
            COUNT(*) as total_records,
            MIN(temperature) as min_temp,
            MAX(temperature) as max_temp,
            AVG(temperature) as avg_temp,
            MIN(timestamp) as earliest_record,
            MAX(timestamp) as latest_record
        FROM {table_name}
    """
    stats = duckdb_handler.execute_query(stats_query).iloc[0]
    
    context.log.info(f"Table {table_name} created with {stats['total_records']} records")
    context.log.info(f"Temperature range: {stats['min_temp']:.1f}°C to {stats['max_temp']:.1f}°C")
    
    # Return metadata for Dagster UI
    return MaterializeResult(
        metadata={
            # Table info
            "table_name": MetadataValue.text(table_name),
            "row_count": MetadataValue.int(table_info["row_count"]),
            "column_count": MetadataValue.int(table_info["column_count"]),
            
            # Statistics
            "min_temperature": MetadataValue.float(float(stats["min_temp"])),
            "max_temperature": MetadataValue.float(float(stats["max_temp"])),
            "avg_temperature": MetadataValue.float(float(stats["avg_temp"])),
            
            # Time range (convert to datetime if string)
            "earliest_record": MetadataValue.text(str(stats["earliest_record"])),
            "latest_record": MetadataValue.text(str(stats["latest_record"])),
            
            # Data preview (as Markdown table)
            "sample_data": MetadataValue.md(
                sample_data.head(5).to_markdown(index=False)
            ),
            
            # DuckDB file path
            "database_path": MetadataValue.path(settings.storage.duckdb_path),
            
            # Summary
            "summary": MetadataValue.md(
                f"""
                ### Warehouse Table Summary
                - **Records**: {table_info["row_count"]:,}
                - **Temperature Range**: {stats["min_temp"]:.1f}°C to {stats["max_temp"]:.1f}°C
                - **Average Temperature**: {stats["avg_temp"]:.1f}°C
                - **Time Span**: {stats["earliest_record"]} to {stats["latest_record"]}
                
                Query this table in Evidence or DuckDB CLI:
                ```sql
                SELECT * FROM {table_name} WHERE temperature > 20
                ```
                """
            ),
        }
    )


# NEXT STEPS FOR UNDERSTANDING DAGSTER:
# ======================================
# 1. After running `dagster dev`, open http://localhost:3000
# 2. Go to "Assets" tab - you'll see both assets with their dependency
# 3. Click on an asset to see its definition, metadata, and logs
# 4. Click "Materialize" to execute the pipeline
# 5. Watch the execution progress in real-time
# 6. Check "Runs" tab to see historical executions
# 7. Explore "Asset Lineage" to visualize data flow
#
# KEY OBSERVABILITY FEATURES:
# - Asset Catalog: All assets in one place
# - Materialization History: When/how often assets are updated
# - Metadata: Rich information about each asset
# - Logs: Detailed execution logs with context
# - Dependency Graph: Visual representation of data lineage
# - Run Status: Success/failure tracking with errors
