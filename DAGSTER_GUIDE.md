# Understanding Dagster Orchestration & Visualization

This guide explains how Dagster orchestrates your ETL pipeline and what you'll see in the UI.

## Core Concepts

### 1. Assets = Data Products

Think of assets as **data products** with lineage tracking:

```python
@asset
def raw_weather_data():
    """Fetch from API → Save to Parquet"""
    # Dagster tracks:
    # - When this was created
    # - What data it produced
    # - Any metadata (row counts, file paths)
    pass
```

**Not just a function!** It's a declaration of:
- What data exists
- How to create it
- What it depends on

### 2. Asset Dependencies

Dependencies create a directed acyclic graph (DAG):

```python
@asset
def raw_weather_data():
    """No dependencies - data source"""
    pass

@asset(deps=[raw_weather_data])  # ← Declares dependency
def weather_warehouse_table():
    """Depends on raw_weather_data"""
    pass
```

**Visual representation in Dagster UI:**
```
┌────────────────────┐
│ raw_weather_data   │
│    (Parquet)       │
└─────────┬──────────┘
          │
          ├─── Dependency Arrow
          ↓
┌────────────────────────┐
│ weather_warehouse_     │
│ table (DuckDB)         │
└────────────────────────┘
```

### 3. Materialization = Execution

**"Materializing" an asset** means:
- Execute the function
- Create/update the data
- Log metadata
- Update lineage graph

**Three ways to materialize:**
1. **Manual**: Click "Materialize" in UI
2. **Scheduled**: Automatic via schedule
3. **Programmatic**: API or CLI

## Dagster UI Walkthrough

### Assets Tab: The Command Center

**What you see:**
```
+------------------------------------------------+
|  Assets                         [Materialize]  |
+------------------------------------------------+
|  Graph View  |  Table View                     |
+------------------------------------------------+
|                                                 |
|     ┌─────────────────┐                       |
|     │ raw_weather_    │                       |
|     │ data            │                       |
|     │ ✓ Fresh         │                       |
|     └────────┬────────┘                       |
|              │                                 |
|              ↓                                 |
|     ┌────────────────┐                        |
|     │ weather_       │                        |
|     │ warehouse_     │                        |
|     │ table          │                        |
|     │ ✓ Fresh        │                        |
|     └────────────────┘                        |
|                                                 |
+------------------------------------------------+
```

**Asset Status Colors:**
- 🟢 **Green (Fresh)**: Recently materialized, up-to-date
- 🟡 **Yellow (Stale)**: Dependency updated, needs re-materialization
- ⚪ **Gray**: Never materialized
- 🔴 **Red**: Last materialization failed

### Asset Details Page

Click any asset to see:

**Tabs:**
1. **Definition**: Source code and description
2. **Activity**: Materialization history
3. **Metadata**: Latest data about the asset
4. **Checks**: Data quality validations
5. **Lineage**: Upstream/downstream graph

**Example Metadata View:**
```
+------------------------------------------------+
| raw_weather_data - Latest Materialization      |
+------------------------------------------------+
| Metadata                                        |
| ┌────────────────────────────────────────────┐|
| │ row_count: 1                               ||
| │ temperature_celsius: 22.5                  ||
| │ parquet_file: ./data/raw/weather/.../      ||
| │ api_provider: openmeteo                    ||
| │ location: (40.7128, -74.0060)             ||
| │                                            ||
| │ Data Summary:                              ||
| │ ┌──────────────────────────────────────┐  ||
| │ │ ### Weather Data Ingestion           │  ||
| │ │ - **Temperature**: 22.5°C            │  ||
| │ │ - **Humidity**: 65%                  │  ||
| │ │ - **Wind Speed**: 15 km/h            │  ||
| │ │ - **City**: New York                 │  ||
| │ └──────────────────────────────────────┘  ||
| └────────────────────────────────────────────┘|
+------------------------------------------------+
```

### Runs Tab: Execution History

**What you see:**
```
+------------------------------------------------+
| Runs                                            |
+------------------------------------------------+
| Run ID        | Status  | Duration | Timestamp  |
+------------------------------------------------+
| abc123def     | ✓       | 12.3s    | 2 mins ago |
| ghi789jkl     | ✓       | 11.8s    | 8 mins ago |
| mno456pqr     | ✗       | 5.2s     | 1 hour ago |
+------------------------------------------------+
```

**Click a run to see:**
- Full execution logs
- Asset-by-asset timeline
- Error stack traces (if failed)
- Metadata from each step

### Overview Tab: Schedules & Status

**What you see:**
```
+------------------------------------------------+
| Overview                                        |
+------------------------------------------------+
| Schedules                                       |
| ┌────────────────────────────────────────────┐|
| │ weather_ingestion_schedule                 ||
| │ Status: ○ OFF  ← Toggle to enable          ||
| │ Cron: 0 */6 * * * (Every 6 hours)         ||
| │ Next tick: N/A (schedule disabled)         ||
| │                                            ||
| │ [Run now]  ← Manual trigger                ||
| └────────────────────────────────────────────┘|
+------------------------------------------------+
| Recent Runs                                     |
| ┌────────────────────────────────────────────┐|
| │ ✓ weather_ingestion_job (2 mins ago)      ||
| │ ✓ weather_ingestion_job (8 mins ago)      ||
| └────────────────────────────────────────────┘|
+------------------------------------------------+
```

## How Orchestration Works

### Scenario 1: Manual Materialization

**You click "Materialize" on `weather_warehouse_table`**

```
Step 1: Dependency Check
├─ Is raw_weather_data fresh?
│  ├─ YES: Skip it
│  └─ NO: Materialize it first
│
Step 2: Execute Assets in Order
├─ Run raw_weather_data()
│  ├─ Fetch from API
│  ├─ Write Parquet
│  └─ Log metadata
│
├─ Run weather_warehouse_table()
│  ├─ Read Parquet
│  ├─ Load to DuckDB
│  └─ Log metadata
│
Step 3: Update UI
├─ Mark assets as "Fresh"
├─ Show execution duration
└─ Display metadata
```

### Scenario 2: Scheduled Execution

**Schedule ticks at 06:00 UTC**

```
Dagster Daemon (background process)
│
├─ Check schedule: weather_ingestion_schedule
│  └─ Cron: 0 */6 * * *
│     └─ Current time: 06:00 UTC ✓ Match!
│
├─ Create Run: weather_ingestion_job
│  └─ Assets to materialize:
│     ├─ raw_weather_data
│     └─ weather_warehouse_table
│
├─ Execute Job (same as manual)
│  ├─ Run in dependency order
│  ├─ Log everything
│  └─ Handle errors
│
└─ Update UI
   ├─ Show in Recent Runs
   └─ Update "Last tick" time
```

### Scenario 3: Failure Handling

**API request fails**

```
Execution Start
│
├─ raw_weather_data()
│  ├─ Attempt 1: Timeout ✗
│  ├─ Attempt 2: Timeout ✗
│  ├─ Attempt 3: Timeout ✗
│  └─ FAIL: Max retries exceeded
│
├─ Mark raw_weather_data as FAILED ✗
│
├─ SKIP weather_warehouse_table
│  └─ Reason: Dependency failed
│
└─ UI Updates
   ├─ Show red ✗ on assets
   ├─ Display error logs
   └─ Preserve last successful data
```

**Key point:** Failed runs don't delete existing data!

## Lineage Tracking

### What is Lineage?

**Lineage** = Understanding data flow and dependencies

**Questions lineage answers:**
- Where does this data come from?
- What uses this data?
- If I change X, what breaks?
- How fresh is this data?

### Visual Lineage Graph

**In Dagster UI:**
```
Sources (APIs, Files)
    ↓
Raw Assets (Parquet)
    ↓
Staging Assets (Cleaned)
    ↓
Marts (Analytics-ready)
    ↓
Dashboards (Evidence)
```

**Our Phase 1 lineage:**
```
Open-Meteo API
    ↓
raw_weather_data (Parquet)
    ↓
weather_warehouse_table (DuckDB)
    ↓
Evidence Dashboard (Phase 1 later)
```

### Automatic Lineage Benefits

1. **Change Impact Analysis**
   - Modify raw_weather_data format
   - Dagster shows: weather_warehouse_table needs update

2. **Data Freshness**
   - See when each asset was last updated
   - Identify stale data

3. **Root Cause Analysis**
   - Dashboard shows wrong data?
   - Trace back through lineage
   - Find which asset has the issue

4. **Documentation**
   - Self-documenting pipeline
   - New team members see full flow
   - No separate docs needed

## Observability Features

### 1. Metadata Logging

**Every asset logs rich metadata:**
```python
return MaterializeResult(
    metadata={
        "row_count": MetadataValue.int(1000),
        "file_size_mb": MetadataValue.float(2.5),
        "temperature_range": MetadataValue.text("15-25°C"),
        "data_preview": MetadataValue.md("...table..."),
    }
)
```

**Benefits:**
- Understand data at a glance
- Spot anomalies (sudden row count drop)
- Debug issues (see exact file paths)

### 2. Execution Logs

**Structured logging with context:**
```
[raw_weather_data] INFO: Starting materialization
[raw_weather_data] INFO: Fetching weather for (40.7128, -74.0060)
[raw_weather_data] INFO: Received 22.5°C
[raw_weather_data] INFO: Writing to ./data/raw/weather/...
[raw_weather_data] SUCCESS: Materialization complete (12.3s)
```

**Searchable, filterable, timestamped**

### 3. Performance Metrics

Dagster tracks:
- Execution duration
- Time between runs
- Asset freshness
- Success/failure rates

### 4. Asset Checks (Phase 2)

```python
@asset_check(asset=raw_weather_data)
def check_temperature_reasonable():
    """Verify temperature is in valid range"""
    df = read_parquet("weather")
    is_valid = df["temperature"].between(-50, 50).all()
    return AssetCheckResult(
        passed=is_valid,
        metadata={"out_of_range_count": (~is_valid).sum()}
    )
```

**UI shows check results next to assets**

## Triggering Mechanisms

### 1. Manual Trigger (Development)

**When to use:**
- Testing new assets
- Ad-hoc data refreshes
- Debugging

**How:**
- UI: Click "Materialize"
- CLI: `dagster asset materialize`

### 2. Schedule (Production)

**When to use:**
- Regular data updates
- Known cadence (hourly, daily)
- Time-based triggers

**Cron examples:**
```
"0 */6 * * *"     # Every 6 hours
"0 0 * * *"       # Daily at midnight
"0 9 * * 1-5"     # Weekdays at 9 AM
"*/15 * * * *"    # Every 15 minutes
```

### 3. Sensors (Phase 2)

**When to use:**
- Event-driven triggers
- File arrival
- External API webhook
- Database changes

**Example:**
```python
@sensor(job=weather_ingestion_job)
def weather_api_updated_sensor():
    """Trigger when new weather data available"""
    if check_api_has_new_data():
        return RunRequest()
```

## Best Practices for Observability

### 1. Rich Metadata

**Good:**
```python
metadata={
    "row_count": MetadataValue.int(1000),
    "avg_temperature": MetadataValue.float(22.5),
    "data_quality_score": MetadataValue.float(0.95),
}
```

**Better:**
```python
metadata={
    # Quantitative
    "row_count": MetadataValue.int(1000),
    "null_count": MetadataValue.int(5),
    
    # Qualitative
    "data_summary": MetadataValue.md("""
    ### Data Quality Report
    - Records: 1,000
    - Nulls: 5 (0.5%)
    - Temperature Range: 15-25°C
    """),
    
    # Paths
    "source_file": MetadataValue.path("data.parquet"),
    
    # Timestamps
    "processed_at": MetadataValue.timestamp(now()),
}
```

### 2. Descriptive Asset Names

**Good:** `weather_data`
**Better:** `raw_weather_observations`
**Best:** `raw_weather_data` + clear description in docstring

### 3. Grouping Assets

```python
@asset(group_name="ingestion")
def raw_weather_data():
    pass

@asset(group_name="warehouse")
def weather_warehouse_table():
    pass
```

**UI groups assets visually**

### 4. Compute Kind Icons

```python
@asset(compute_kind="python")
def extract():
    pass

@asset(compute_kind="duckdb")
def load():
    pass
```

**UI shows technology icons**

## Troubleshooting with Dagster UI

### Problem: Asset won't materialize

**Steps:**
1. Check "Runs" tab for error
2. Click failed run
3. Review logs and stack trace
4. Fix code
5. Re-materialize

### Problem: Stale data

**Steps:**
1. Check asset last materialized time
2. Verify schedule is enabled
3. Check daemon status (Overview tab)
4. Manually trigger to fix immediately

### Problem: Slow pipeline

**Steps:**
1. Check run duration trends
2. Review execution timeline
3. Identify bottleneck asset
4. Optimize that step

## Summary

### What You've Learned

✅ **Assets**: Declarative data products
✅ **Dependencies**: Automatic execution ordering
✅ **Materialization**: Creating/updating data
✅ **Schedules**: Automated triggers
✅ **Lineage**: Data flow visualization
✅ **Observability**: Metadata, logs, metrics
✅ **UI Navigation**: Assets, Runs, Overview tabs

### Key Takeaways

1. **Dagster is a data orchestrator**, not just a scheduler
2. **Assets represent data products**, not just functions
3. **Lineage is automatic**, no manual tracking
4. **Observability is built-in**, no separate monitoring setup
5. **UI is the control center**, everything visible in one place

### Next Steps

- Run your pipeline multiple times
- Explore all UI tabs
- Enable the schedule
- Check data in DuckDB
- Ready for Phase 2! 🚀
