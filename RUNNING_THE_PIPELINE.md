# Running Your Weather Analytics Pipeline

## Quick Start (After `dagster dev` is running)

### ✅ What's Fixed
Added the `weather_ingestion_job` to Definitions so it appears in the Dagster UI Jobs tab.

---

## 🎯 Three Ways to Run the Pipeline

### Method 1: Via Jobs Tab (RECOMMENDED)
**Best for**: Running the complete pipeline with both assets

1. Open Dagster UI: **http://localhost:3000**
2. Go to **"Jobs"** tab (top navigation)
3. Click **"weather_ingestion_job"**
4. Click **"Launchpad"** button (top right)
5. Click **"Launch Run"** button (bottom right)
6. Watch real-time execution in the **"Runs"** tab

**What it does:**
- Fetches weather from Open-Meteo API (New York by default)
- Saves to Parquet: `data/raw/weather/year=2025/month=11/day=04/*.parquet`
- Loads into DuckDB: `data/warehouse/analytics.duckdb`
- Shows metadata (temperature, row counts, statistics)

---

### Method 2: Via Assets Tab
**Best for**: Running individual assets or testing dependencies

1. Go to **"Assets"** tab
2. You'll see the asset graph:
   ```
   raw_weather_data → weather_warehouse_table
   ```
3. Select **"weather_warehouse_table"** (auto-selects dependency)
4. Click **"Materialize selected"** button
5. Watch execution progress

**Pro tip:** You can also run just `raw_weather_data` alone by selecting only it.

---

### Method 3: Via Schedule (Automated)
**Best for**: Production automated runs every 6 hours

1. Go to **"Overview"** → **"Schedules"**
2. Find **"weather_ingestion_schedule"**
3. Toggle from **OFF** to **ON**
4. Schedule will run automatically at: 00:00, 06:00, 12:00, 18:00 UTC
5. Or click **"Run now"** to trigger immediately

**Schedule details:**
- Cron: `0 */6 * * *` (every 6 hours)
- Timezone: UTC
- Default status: STOPPED (you must enable it)

---

## 📊 Understanding the Dagster UI

### Assets Tab
- **Asset Catalog**: All data products (raw_weather_data, weather_warehouse_table)
- **Dependency Graph**: Visual arrows showing data flow
- **Status Colors**:
  - ⚪ Gray: Never materialized
  - 🟢 Green: Fresh/recent
  - 🟡 Yellow: Stale
  - 🔴 Red: Failed

### Jobs Tab
- **weather_ingestion_job**: Your main pipeline
- **Launchpad**: Configure and launch runs
- **Run History**: Past executions

### Runs Tab
- **All Executions**: Manual + scheduled runs
- **Status**: Success ✅, Failed ❌, In Progress ⏳
- **Logs**: Click any run to see detailed logs
- **Steps**: Each asset shows as a step with timing

### Overview Tab
- **Schedules**: Enable/disable automated runs
- **Daemon Status**: Check if background daemon is healthy
- **Recent Runs**: Quick view of latest executions

---

## 🔍 Viewing Your Data

### After Running the Pipeline

**1. Check Parquet Files:**
```powershell
Get-ChildItem -Recurse data/raw/weather/
```
You'll see partitioned structure:
```
data/raw/weather/
  year=2025/
    month=11/
      day=04/
        weather_<timestamp>.parquet
```

**2. Query DuckDB:**
```powershell
poetry run python -c "import duckdb; conn = duckdb.connect('data/warehouse/analytics.duckdb'); print(conn.execute('SELECT * FROM weather_raw ORDER BY timestamp DESC LIMIT 5').df())"
```

**3. View Metadata in Dagster:**
- Click on any asset after materialization
- Scroll to **"Materializations"** section
- Expand latest event to see:
  - Row counts
  - Temperature statistics
  - File paths
  - Sample data preview
  - Execution timing

---

## 🐛 Troubleshooting

### "No jobs appear in Jobs tab"
**Solution:** Restart Dagster daemon to reload definitions:
```powershell
# Stop: Ctrl+C in the terminal running dagster dev
# Start:
poetry run dagster dev -f services/dagster/definitions.py
```

### "Asset materialization fails"
**Check:**
1. `.env` file exists (copy from `.env.example`)
2. Internet connection (API call to Open-Meteo)
3. Disk space for Parquet/DuckDB files
4. Logs in Dagster UI → Runs → [Your Run] → Logs

### "Schedule doesn't run"
**Verify:**
1. Schedule is toggled **ON** in Overview → Schedules
2. Daemon is running (green status in Overview)
3. Check "Next tick" time matches your timezone expectation

### "Can't access Dagster UI"
**Verify:**
```powershell
# Check if port 3000 is in use
netstat -an | findstr :3000
```
If blocked, change port in `.env`:
```
DAGSTER_WEBSERVER_PORT=3001
```

---

## 📈 What to Expect on First Run

### Successful Execution Shows:
1. **API Call**: Fetches weather for New York (40.7128°N, -74.0060°W)
2. **Parquet Write**: Creates ~1KB file with weather data
3. **DuckDB Load**: Creates table `weather_raw` with 1 row
4. **Metadata**:
   - Temperature: ~10-20°C (varies by season)
   - Humidity: ~50-80%
   - Wind speed: ~5-15 km/h
   - File paths shown in metadata

### Execution Time:
- First run: ~5-10 seconds (includes API call)
- Subsequent runs: ~3-5 seconds (cached connections)

### Storage Created:
```
data/
├── raw/weather/year=2025/month=11/day=04/*.parquet  (~1KB per run)
├── warehouse/analytics.duckdb                        (~100KB)
└── warehouse/analytics.duckdb.wal                    (Write-Ahead Log)
```

---

## 🎓 Learning the Dagster Asset Model

### Key Concepts:

**Asset** = Data Product
- Each asset represents a dataset (Parquet file, DB table, etc.)
- Assets declare dependencies: `deps=[raw_weather_data]`
- Dagster tracks lineage automatically

**Materialization** = Creating/Updating an Asset
- Click "Materialize" → Dagster runs the asset function
- Returns metadata (row counts, statistics, paths)
- Stored in Dagster's event log

**Job** = Collection of Assets
- Groups assets that run together
- Can have configuration (launchpad)
- Schedulable and triggerable

**Schedule** = Automated Job Execution
- Cron-based timing
- Runs in daemon process
- Toggle ON/OFF in UI

---

## 🚀 Next Steps

### Phase 1 Completion:
- [x] Core pipeline working (API → Parquet → DuckDB)
- [x] Dagster assets with lineage
- [x] Scheduling configured
- [ ] Docker Compose setup
- [ ] Evidence dashboard
- [ ] Pre-commit hooks
- [ ] Unit tests

### Try This Next:
1. **Run the job multiple times** → Watch data accumulate in DuckDB
2. **Enable the schedule** → Let it run automatically for a day
3. **Change location** → Edit `.env` to fetch weather for Paris:
   ```
   WEATHER_API_DEFAULT_LATITUDE=48.8566
   WEATHER_API_DEFAULT_LONGITUDE=2.3522
   ```
4. **Query historical data** → Use DuckDB CLI or Python to analyze trends

---

## 📚 Reference

- **Dagster Docs**: https://docs.dagster.io
- **Open-Meteo API**: https://open-meteo.com/en/docs
- **DuckDB Docs**: https://duckdb.org/docs/
- **Project Docs**: See `START_HERE.md`, `DAGSTER_GUIDE.md`

---

**Pro Tip:** Keep the Dagster UI open while running the pipeline - the real-time logs and metadata visualization is incredibly powerful for understanding data flow! 🎯
