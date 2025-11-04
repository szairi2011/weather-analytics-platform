"""
DuckDB Warehouse Handler

DuckDB is an embedded analytical database perfect for data warehouses.

Why DuckDB?
- Embedded: No server to manage, runs in-process
- Fast: Vectorized execution, 10-100x faster than SQLite for analytics
- Parquet native: Query Parquet files directly without loading
- SQL interface: Standard SQL for familiarity
- Zero dependencies: Single binary, no external requirements

Key Features:
- Direct Parquet scanning: Query files without ETL
- CREATE TABLE AS: Materialize query results
- Views: Virtual tables for common queries
- COPY: Efficient bulk loading

Example Queries:
    -- Query Parquet directly
    SELECT * FROM parquet_scan('data/raw/weather/**/*.parquet')
    WHERE temperature > 20
    
    -- Create materialized table
    CREATE TABLE weather_daily AS
    SELECT date, city, AVG(temperature) as avg_temp
    FROM parquet_scan('data/raw/weather/**/*.parquet')
    GROUP BY date, city
"""

from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
from loguru import logger

from etl_core.config.settings import StorageConfig


class DuckDBHandler:
    """
    Handler for DuckDB warehouse operations
    
    Provides methods to create tables, load data from Parquet,
    execute queries, and manage the warehouse lifecycle.
    
    Usage:
        handler = DuckDBHandler(storage_config)
        handler.create_table_from_parquet("weather", "data/raw/weather/**/*.parquet")
        df = handler.execute_query("SELECT * FROM weather LIMIT 10")
    """

    def __init__(self, config: StorageConfig):
        """
        Initialize DuckDB handler
        
        Args:
            config: Storage configuration with DuckDB path
        """
        self.config = config
        self.db_path = config.duckdb_path
        
        # Ensure database directory exists
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        
        logger.info(f"Initialized DuckDBHandler with db_path={self.db_path}")

    def get_connection(self) -> duckdb.DuckDBPyConnection:
        """
        Get a connection to the DuckDB database
        
        DuckDB supports multiple concurrent reads but single write.
        For production, consider connection pooling.
        
        Returns:
            duckdb.DuckDBPyConnection: Database connection
            
        Example:
            conn = handler.get_connection()
            result = conn.execute("SELECT COUNT(*) FROM weather").fetchone()
            conn.close()
        """
        try:
            conn = duckdb.connect(str(self.db_path))
            logger.debug(f"Opened connection to {self.db_path}")
            return conn
        except Exception as e:
            logger.error(f"Failed to connect to DuckDB: {e}")
            raise

    def create_table_from_parquet(
        self,
        table_name: str,
        parquet_path: str | Path,
        replace: bool = True,
    ) -> None:
        """
        Create a DuckDB table from Parquet files
        
        This materializes the Parquet data into a DuckDB table for faster queries.
        Use glob patterns to load multiple files: 'data/raw/weather/**/*.parquet'
        
        Args:
            table_name: Name of the table to create
            parquet_path: Path to Parquet file(s), supports globs
            replace: Whether to replace existing table or append
            
        Example:
            # Create table from all weather parquet files
            handler.create_table_from_parquet(
                "weather_raw",
                "data/raw/weather/**/*.parquet"
            )
        """
        conn = self.get_connection()
        
        try:
            # Check if table exists
            table_exists = conn.execute(
                f"SELECT COUNT(*) FROM information_schema.tables WHERE table_name = '{table_name}'"
            ).fetchone()[0] > 0
            
            if table_exists and replace:
                logger.info(f"Dropping existing table: {table_name}")
                conn.execute(f"DROP TABLE IF EXISTS {table_name}")
            
            # Create table from Parquet
            # DuckDB automatically infers schema from Parquet metadata
            create_sql = f"""
                CREATE TABLE {table_name} AS
                SELECT * FROM parquet_scan('{parquet_path}')
            """
            
            logger.info(f"Creating table {table_name} from {parquet_path}")
            conn.execute(create_sql)
            
            # Get row count for logging
            row_count = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
            
            logger.success(f"Created table {table_name} with {row_count} rows")
            
        except Exception as e:
            logger.error(f"Error creating table {table_name}: {e}")
            raise
        finally:
            conn.close()

    def execute_query(self, query: str) -> pd.DataFrame:
        """
        Execute SQL query and return results as DataFrame
        
        Args:
            query: SQL query to execute
            
        Returns:
            pd.DataFrame: Query results
            
        Example:
            df = handler.execute_query('''
                SELECT city, AVG(temperature) as avg_temp
                FROM weather_raw
                GROUP BY city
                ORDER BY avg_temp DESC
            ''')
        """
        conn = self.get_connection()
        
        try:
            logger.debug(f"Executing query: {query[:100]}...")
            result = conn.execute(query).df()
            logger.success(f"Query returned {len(result)} rows")
            return result
        except Exception as e:
            logger.error(f"Query execution failed: {e}")
            raise
        finally:
            conn.close()

    def insert_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        if_exists: str = "append",
    ) -> None:
        """
        Insert DataFrame into DuckDB table
        
        Args:
            df: DataFrame to insert
            table_name: Target table name
            if_exists: Action if table exists ('fail', 'replace', 'append')
            
        Example:
            df = pd.DataFrame([{"city": "NYC", "temp": 20}])
            handler.insert_dataframe(df, "weather_raw", if_exists="append")
        """
        if df.empty:
            logger.warning(f"Skipping insert of empty DataFrame to {table_name}")
            return
        
        conn = self.get_connection()
        
        try:
            logger.info(f"Inserting {len(df)} rows into {table_name}")
            
            # Register DataFrame as temporary view
            conn.register("temp_df", df)
            
            # Check if table exists
            table_exists = conn.execute(
                f"SELECT COUNT(*) FROM information_schema.tables WHERE table_name = '{table_name}'"
            ).fetchone()[0] > 0
            
            if not table_exists or if_exists == "replace":
                # Create or replace table
                conn.execute(f"DROP TABLE IF EXISTS {table_name}")
                conn.execute(f"CREATE TABLE {table_name} AS SELECT * FROM temp_df")
            elif if_exists == "append":
                # Append to existing table
                conn.execute(f"INSERT INTO {table_name} SELECT * FROM temp_df")
            else:
                raise ValueError(f"Table {table_name} exists and if_exists='{if_exists}'")
            
            logger.success(f"Successfully inserted {len(df)} rows into {table_name}")
            
        except Exception as e:
            logger.error(f"Error inserting into {table_name}: {e}")
            raise
        finally:
            conn.close()

    def get_table_info(self, table_name: str) -> dict[str, Any]:
        """
        Get metadata about a DuckDB table
        
        Args:
            table_name: Name of the table
            
        Returns:
            dict: Table metadata (row count, columns, size)
        """
        conn = self.get_connection()
        
        try:
            # Check if table exists
            table_exists = conn.execute(
                f"SELECT COUNT(*) FROM information_schema.tables WHERE table_name = '{table_name}'"
            ).fetchone()[0] > 0
            
            if not table_exists:
                return {"exists": False}
            
            # Get row count
            row_count = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
            
            # Get columns
            columns = conn.execute(
                f"SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '{table_name}'"
            ).df()
            
            info = {
                "exists": True,
                "row_count": row_count,
                "column_count": len(columns),
                "columns": columns.to_dict("records"),
            }
            
            logger.debug(f"Table info for {table_name}: row_count={row_count}")
            
            return info
            
        except Exception as e:
            logger.error(f"Error getting table info for {table_name}: {e}")
            raise
        finally:
            conn.close()

    def create_view(self, view_name: str, query: str) -> None:
        """
        Create a view for common queries
        
        Views are virtual tables that execute a query when accessed.
        Useful for creating reusable analytical queries.
        
        Args:
            view_name: Name of the view to create
            query: SQL query defining the view
            
        Example:
            handler.create_view("weather_daily_avg", '''
                SELECT
                    DATE_TRUNC('day', timestamp) as date,
                    city_name,
                    AVG(temperature) as avg_temp
                FROM weather_raw
                GROUP BY date, city_name
            ''')
        """
        conn = self.get_connection()
        
        try:
            conn.execute(f"DROP VIEW IF EXISTS {view_name}")
            conn.execute(f"CREATE VIEW {view_name} AS {query}")
            logger.success(f"Created view: {view_name}")
        except Exception as e:
            logger.error(f"Error creating view {view_name}: {e}")
            raise
        finally:
            conn.close()
