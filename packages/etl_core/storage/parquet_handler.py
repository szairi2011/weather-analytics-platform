"""
Parquet Storage Handler

This module provides utilities for reading/writing Parquet files.

Why Parquet?
- Columnar format: Efficient for analytical queries
- Compression: 10-100x smaller than CSV
- Schema evolution: Add/remove columns safely
- Partitioning: Filter data without reading everything
- Integration: Works seamlessly with Pandas, Dask, DuckDB

Key Concepts:
- Partitioning: Organize files by date/city for fast filtering
- Append mode: Add new data without rewriting existing files
- Metadata: Store file creation time, row counts, etc.
"""

from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
from loguru import logger

from etl_core.config.settings import StorageConfig


class ParquetHandler:
    """
    Handler for Parquet file operations
    
    Provides methods to write and read Parquet files with
    optional partitioning for efficient data organization.
    
    Usage:
        handler = ParquetHandler(storage_config)
        handler.write_dataframe(df, "weather", partition_date=datetime.now())
        df = handler.read_dataframe("weather")
    """

    def __init__(self, config: StorageConfig):
        """
        Initialize Parquet handler
        
        Args:
            config: Storage configuration with paths and settings
        """
        self.config = config
        logger.info(f"Initialized ParquetHandler with base_path={config.parquet_base_path}")

    def write_dataframe(
        self,
        df: pd.DataFrame,
        dataset_name: str,
        partition_date: datetime | None = None,
        append: bool = True,
    ) -> Path:
        """
        Write DataFrame to Parquet file with optional partitioning
        
        The file structure will look like:
        data/raw/weather/year=2025/month=11/day=04/data.parquet
        
        This allows DuckDB to efficiently filter by date:
        SELECT * FROM parquet_scan('data/raw/weather/**/*.parquet')
        WHERE year = 2025 AND month = 11
        
        Args:
            df: Pandas DataFrame to write
            dataset_name: Name of the dataset (e.g., "weather")
            partition_date: Date for partitioning (uses current date if None)
            append: Whether to append to existing files or overwrite
            
        Returns:
            Path: Full path to written Parquet file
            
        Example:
            df = pd.DataFrame([{"temp": 20, "city": "NYC"}])
            path = handler.write_dataframe(df, "weather")
            print(f"Wrote {len(df)} rows to {path}")
        """
        if df.empty:
            logger.warning(f"Skipping write of empty DataFrame for {dataset_name}")
            return self.config.parquet_base_path / dataset_name

        # Build output path with optional partitioning
        output_dir = self.config.parquet_base_path / dataset_name
        
        if self.config.partition_by_date and partition_date:
            # Create partition directories (e.g., year=2025/month=11/day=04)
            partition_path = partition_date.strftime(self.config.partition_format)
            output_dir = output_dir / partition_path
        
        # Create directory structure
        output_dir.mkdir(parents=True, exist_ok=True)
        
        # Generate filename with timestamp for uniqueness
        timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_file = output_dir / f"data_{timestamp_str}.parquet"
        
        logger.info(f"Writing {len(df)} rows to {output_file}")
        
        # Write Parquet file with compression
        df.to_parquet(
            output_file,
            engine="pyarrow",
            compression="snappy",  # Good balance of speed/size
            index=False,  # Don't store pandas index
        )
        
        logger.success(f"Successfully wrote {len(df)} rows to {output_file}")
        
        return output_file

    def read_dataframe(
        self,
        dataset_name: str,
        filters: list[tuple[str, str, Any]] | None = None,
    ) -> pd.DataFrame:
        """
        Read Parquet files into DataFrame
        
        Supports reading partitioned datasets efficiently.
        PyArrow can push down filters to avoid reading unnecessary files.
        
        Args:
            dataset_name: Name of the dataset to read
            filters: PyArrow filter expressions, e.g.:
                     [("year", "=", 2025), ("month", ">=", 11)]
                     
        Returns:
            pd.DataFrame: Combined data from all matching files
            
        Example:
            # Read all weather data
            df = handler.read_dataframe("weather")
            
            # Read only November 2025 data
            df = handler.read_dataframe(
                "weather",
                filters=[("year", "=", 2025), ("month", "=", 11)]
            )
        """
        dataset_path = self.config.parquet_base_path / dataset_name
        
        if not dataset_path.exists():
            logger.warning(f"Dataset path does not exist: {dataset_path}")
            return pd.DataFrame()
        
        # Find all Parquet files in the dataset
        parquet_files = list(dataset_path.rglob("*.parquet"))
        
        if not parquet_files:
            logger.warning(f"No Parquet files found in {dataset_path}")
            return pd.DataFrame()
        
        logger.info(f"Reading {len(parquet_files)} Parquet file(s) from {dataset_path}")
        
        # Read all files (PyArrow handles partitioning automatically)
        try:
            if len(parquet_files) == 1:
                # Single file - simple read
                df = pd.read_parquet(parquet_files[0], filters=filters)
            else:
                # Multiple files - read as dataset
                df = pd.read_parquet(
                    dataset_path,
                    filters=filters,
                    engine="pyarrow",
                )
            
            logger.success(f"Successfully read {len(df)} rows from {dataset_name}")
            return df
            
        except Exception as e:
            logger.error(f"Error reading Parquet files from {dataset_path}: {e}")
            raise

    def get_dataset_info(self, dataset_name: str) -> dict[str, Any]:
        """
        Get metadata about a Parquet dataset
        
        Useful for observability and debugging.
        
        Args:
            dataset_name: Name of the dataset
            
        Returns:
            dict: Dataset metadata (file count, total size, etc.)
        """
        dataset_path = self.config.parquet_base_path / dataset_name
        
        if not dataset_path.exists():
            return {"exists": False}
        
        parquet_files = list(dataset_path.rglob("*.parquet"))
        
        total_size = sum(f.stat().st_size for f in parquet_files)
        
        info = {
            "exists": True,
            "path": str(dataset_path),
            "file_count": len(parquet_files),
            "total_size_mb": round(total_size / (1024 * 1024), 2),
            "latest_file": max(parquet_files, key=lambda p: p.stat().st_mtime).name
            if parquet_files
            else None,
        }
        
        logger.debug(f"Dataset info for {dataset_name}: {info}")
        
        return info
