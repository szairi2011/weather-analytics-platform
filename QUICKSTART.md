# Phase 1 Quick Start Guide

Welcome! This guide will walk you through running your weather analytics pipeline for the first time.

## Prerequisites Checklist

- [ ] Python 3.11 or higher installed
- [ ] Poetry installed ([Install Guide](https://python-poetry.org/docs/#installation))
- [ ] Internet connection (for API calls and package downloads)

## Step 1: Install Dependencies (~2-3 minutes)

```powershell
# Navigate to project root
cd c:\Users\sofiane\work\learn-etl

# Install all Python packages using Poetry
poetry install

# This installs: dagster, dask, duckdb, pandas, httpx, and all other dependencies
# You'll see progress bars as packages download
```

**What's happening?**
- Poetry reads `pyproject.toml`
- Creates a virtual environment
- Installs all dependencies with correct versions
- Makes your packages (`etl_core`, `extractors`, `data_models`) importable

## Step 2: Configure Environment (~1 minute)

```powershell
# Copy the example environment file
copy .env.example .env

# Optional: Edit .env to customize settings
# For Phase 1, defaults work perfectly!
```

**Default Configuration:**
- API: Open-Meteo (free, no API key needed)
- Location: New York City (40.7128, -74.0060)
- Schedule: Every 6 hours (disabled by default)
- Storage: `./data/` directory

## Step 3: Start Dagster (~30 seconds)

```powershell
# Activate Poetry's virtual environment
poetry shell

# Start Dagster development server
dagster dev -f services/dagster/definitions.py
```

**Expected output:**
```
Serving dagster-webserver on http://127.0.0.1:3000 in process 12345
```

**Keep this terminal open!** Dagster is now running.

## Step 4: Open Dagster UI

1. Open your browser
2. Navigate to: **http://localhost:3000**
3. You should see the Dagster UI!

## Step 5: Explore the Asset Graph

In Dagster UI:

1. Click **"Assets"** tab (left sidebar)
2. You'll see two assets:
   - `raw_weather_data` (Parquet)
   - `weather_warehouse_table` (DuckDB)
3. Notice the arrow showing the dependency

**Graph Visualization:**
```
raw_weather_data → weather_warehouse_table
```

## Step 6: Materialize Your First Asset (~10-15 seconds)

**Method 1: Individual Asset**
1. Click on `raw_weather_data`
2. Click blue **"Materialize"** button (top right)
3. Watch the execution in real-time!

**Method 2: Full Pipeline**
1. In Assets tab, click `weather_warehouse_table`
2. Check the box for "Also materialize upstream dependencies"
3. Click **"Materialize selected"**
4. Both assets will run in order

**What you'll see:**
- Real-time logs streaming
- Progress indicator
- Success checkmark when complete

## Step 7: View Asset Metadata

After materialization completes:

1. Click on `raw_weather_data` asset
2. Click **"Latest Materialization"** tab
3. Explore the metadata:
   - ✅ Row count: 1
   - 🌡️ Temperature (in Celsius)
   - 📁 Parquet file path
   - 📍 Location coordinates
   - 📊 Data summary (Markdown formatted)

4. Click on `weather_warehouse_table`
5. Check its metadata:
   - Row count
   - Temperature statistics (min/max/avg)
   - Sample data table
   - Time range
   - DuckDB file path

## Step 8: Check the Data Files

```powershell
# View the generated data structure
ls data/ -Recurse

# You should see:
# data/raw/weather/year=2025/month=11/day=04/data_YYYYMMDD_HHMMSS.parquet
# data/warehouse/analytics.duckdb
```

## Step 9: Query the Data Directly

Open a new PowerShell window:

```powershell
# Activate the environment
poetry shell

# Start Python
python

# Query DuckDB directly
>>> import duckdb
>>> conn = duckdb.connect('./data/warehouse/analytics.duckdb')
>>> result = conn.execute("SELECT * FROM weather_raw").df()
>>> print(result)
>>> conn.close()
```

**You should see:**
- Your weather observation(s)
- All columns: timestamp, temperature, humidity, etc.

## Step 10: Enable Automatic Schedule (Optional)

Back in Dagster UI:

1. Click **"Overview"** tab
2. Find **"Schedules"** section
3. Locate `weather_ingestion_schedule`
4. Toggle from **OFF** to **ON**
5. Note the "Next tick" time

**Now the pipeline runs automatically every 6 hours!**

To disable: Just toggle back to OFF.

## Understanding What You Built

### Data Flow
```
Open-Meteo API
     ↓ (HTTP Request)
raw_weather_data asset
     ↓ (Writes Parquet)
Parquet File (./data/raw/weather/.../data.parquet)
     ↓ (Reads Parquet)
weather_warehouse_table asset
     ↓ (Creates Table)
DuckDB Table (weather_raw in analytics.duckdb)
```

### Key Concepts You've Learned

1. **Assets**: Data products with automatic lineage
2. **Dependencies**: Assets declare what they need (`deps=[...]`)
3. **Materialization**: Creating/updating an asset
4. **Metadata**: Rich information about each asset
5. **Schedules**: Automated execution on a timer
6. **Observability**: Logs, metrics, and data lineage

## Troubleshooting

### "Module not found" errors
```powershell
# Reinstall packages
poetry install
```

### "Port 3000 already in use"
```powershell
# Kill existing Dagster process or use different port
dagster dev -f services/dagster/definitions.py -p 3001
```

### "Cannot connect to API"
- Check internet connection
- Verify `.env` has correct `WEATHER_API_BASE_URL`
- API might be temporarily down (try again in a minute)

### "Import errors" in code
- Ignore these during scaffolding
- They'll resolve after `poetry install`

## Next Steps

### Immediate Actions:
1. ✅ Run the pipeline multiple times to collect data
2. ✅ Experiment with different locations (edit `.env`)
3. ✅ Check execution logs in Dagster UI
4. ✅ Query DuckDB with SQL

### Phase 1 Completion Goals:
- [ ] Pipeline runs successfully
- [ ] Data visible in Parquet files
- [ ] DuckDB table populated
- [ ] Understand asset dependencies
- [ ] Comfortable with Dagster UI

### Coming in Phase 2:
- Multiple cities (10-50 locations)
- Dask parallel processing
- Data quality checks
- Incremental loads
- Evidence dashboards
- Docker deployment

## Dagster UI Feature Guide

### Assets Tab
- **Graph View**: Visual dependency diagram
- **Table View**: List of all assets with status
- **Asset Details**: Click any asset for definition, metadata, lineage

### Runs Tab
- **Run History**: All past executions
- **Run Details**: Click a run for logs and timeline
- **Filters**: Filter by status (success/failure)

### Overview Tab
- **Schedules**: Toggle automated runs
- **Sensors**: Event-driven triggers (Phase 2)
- **Resources**: Shared services (Phase 2)

### Asset Lineage
- **Upstream**: What this asset depends on
- **Downstream**: What depends on this asset
- **Impact Analysis**: See affected assets

## Questions & Exploration

Try these to deepen understanding:

1. **What happens if the API fails?**
   - Disconnect internet, try materializing
   - Check error logs in Dagster UI

2. **How does partitioning work?**
   - Run pipeline multiple times
   - Check `data/raw/weather/` directory structure

3. **Can I change the location?**
   - Edit `.env`: Set new lat/lon
   - Restart Dagster
   - Materialize again

4. **How do I see historical data?**
   - Query DuckDB: `SELECT * FROM weather_raw ORDER BY timestamp DESC`

5. **What's in the metadata?**
   - Click any asset → "Latest Materialization" → Explore all tabs

## Congratulations! 🎉

You've successfully:
- ✅ Built a production-quality ETL pipeline
- ✅ Integrated multiple technologies (Dagster, DuckDB, Parquet)
- ✅ Implemented observability and lineage tracking
- ✅ Created automated scheduling
- ✅ Learned modern data engineering practices

**You're ready to evolve to Phase 2!**
