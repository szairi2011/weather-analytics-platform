# Project File Structure

This document shows the complete file structure and explains each component.

## Directory Tree

```
weather-analytics-platform/
│
├── 📚 Documentation
│   ├── README.md                    # Project overview and quick reference
│   ├── START_HERE.md               # ⭐ Begin here! Quick start guide
│   ├── QUICKSTART.md               # Detailed step-by-step instructions
│   ├── DAGSTER_GUIDE.md            # Dagster concepts and UI walkthrough
│   ├── PROJECT_PLAN.md             # Full roadmap through all phases
│   ├── PHASE1_COMPLETE.md          # What you've accomplished
│   └── .gitignore                  # Git exclusions
│
├── ⚙️ Configuration
│   ├── pyproject.toml              # Poetry dependencies and tool config
│   ├── .env.example                # Environment variables template
│   └── poetry.lock                 # (Generated) Locked dependency versions
│
├── 📦 Packages (Reusable Python Code)
│   ├── etl_core/                   # Core utilities
│   │   ├── __init__.py
│   │   ├── config/                 # Configuration management
│   │   │   ├── __init__.py
│   │   │   └── settings.py         # ✅ Pydantic Settings (env-driven)
│   │   └── storage/                # Data persistence
│   │       ├── __init__.py
│   │       ├── parquet_handler.py  # ✅ Parquet read/write operations
│   │       └── duckdb_handler.py   # ✅ DuckDB warehouse operations
│   │
│   ├── extractors/                 # API clients
│   │   ├── __init__.py
│   │   └── openmeteo.py            # ✅ Open-Meteo weather API client
│   │
│   └── data_models/                # Data schemas
│       ├── __init__.py
│       └── raw/                    # Raw data models
│           ├── __init__.py
│           └── weather.py          # ✅ Weather data Pydantic models
│
├── 🎯 Services (Orchestration & Visualization)
│   └── dagster/                    # Dagster orchestration
│       ├── __init__.py
│       ├── assets/                 # Data assets
│       │   ├── __init__.py
│       │   └── ingestion.py        # ✅ Weather ingestion pipeline
│       ├── schedules.py            # ✅ Automated scheduling (cron)
│       └── definitions.py          # ✅ Dagster entry point
│
├── 💾 Data (Generated at Runtime)
│   ├── raw/                        # Raw Parquet files
│   │   └── weather/                # Weather dataset
│   │       └── year=YYYY/
│   │           └── month=MM/
│   │               └── day=DD/
│   │                   └── data_*.parquet
│   ├── staging/                    # Cleaned data (Phase 2)
│   ├── marts/                      # Analytics-ready (Phase 2)
│   └── warehouse/                  # DuckDB databases
│       └── analytics.duckdb        # Main analytical database
│
└── 🧪 Tests (Phase 1: Minimal, Phase 2+: Comprehensive)
    ├── unit/                       # Unit tests
    ├── integration/                # Integration tests
    └── e2e/                        # End-to-end tests
```

## File Purposes

### Documentation Files

| File | Purpose | When to Read |
|------|---------|--------------|
| `START_HERE.md` | Quick start instructions | **First!** |
| `QUICKSTART.md` | Detailed walkthrough | After setup |
| `DAGSTER_GUIDE.md` | Dagster concepts | To understand UI |
| `README.md` | Project overview | For reference |
| `PROJECT_PLAN.md` | Full roadmap | Planning next steps |
| `PHASE1_COMPLETE.md` | What you built | Checkpoint review |

### Configuration Files

| File | Purpose | Edit? |
|------|---------|-------|
| `pyproject.toml` | Poetry dependencies, tool configs | When adding packages |
| `.env.example` | Environment variable template | Copy to `.env` first |
| `.env` | Your local configuration | Yes (not in git) |
| `.gitignore` | Git exclusions | Rarely |

### Core Python Packages

#### `etl_core` - Shared Utilities

| File | What It Does |
|------|--------------|
| `config/settings.py` | Environment-driven configuration with Pydantic |
| `storage/parquet_handler.py` | Read/write Parquet files with partitioning |
| `storage/duckdb_handler.py` | DuckDB operations (create tables, query, insert) |

#### `extractors` - API Clients

| File | What It Does |
|------|--------------|
| `openmeteo.py` | Async weather API client with retry logic |

#### `data_models` - Data Schemas

| File | What It Does |
|------|--------------|
| `raw/weather.py` | Pydantic models for weather data validation |

### Services

#### `dagster` - Orchestration

| File | What It Does |
|------|--------------|
| `assets/ingestion.py` | Pipeline assets (raw_weather_data, weather_warehouse_table) |
| `schedules.py` | Automated scheduling (every 6 hours) |
| `definitions.py` | Dagster entry point (loads assets, schedules) |

## How Files Work Together

### Data Flow

```
1. Configuration Loading
   .env → settings.py → Creates Config objects

2. API Request
   definitions.py → ingestion.py → openmeteo.py
   → HTTP request → Pydantic validation

3. Storage (Parquet)
   weather.py (validated) → parquet_handler.py
   → Writes to data/raw/weather/...

4. Warehouse Loading
   parquet_handler.py (reads) → duckdb_handler.py
   → Creates table in analytics.duckdb

5. Observability
   All steps → Log metadata → Dagster UI
```

### Import Flow

```python
# Dagster definitions.py
from services.dagster.assets import ingestion

# ingestion.py
from etl_core.config.settings import get_settings
from etl_core.storage.parquet_handler import ParquetHandler
from etl_core.storage.duckdb_handler import DuckDBHandler
from extractors.openmeteo import OpenMeteoClient
from data_models.raw.weather import WeatherData

# Everything connects through these imports
```

## Key Design Patterns

### 1. Separation of Concerns

```
packages/              # Reusable business logic
services/dagster/      # Orchestration layer
data/                  # Persistent storage
```

### 2. Configuration Hierarchy

```
.env file
    ↓
settings.py (Pydantic)
    ↓
Resource initialization
    ↓
Asset execution
```

### 3. Asset Dependencies

```python
raw_weather_data()                    # No dependencies
    ↓
weather_warehouse_table()             # Depends on raw_weather_data
    ↓
(Phase 2) weather_daily_aggregations() # Depends on warehouse_table
```

## Generated at Runtime

These directories/files appear after running the pipeline:

```
data/raw/weather/year=2025/month=11/day=04/data_*.parquet
data/warehouse/analytics.duckdb
__pycache__/
poetry.lock (after poetry install)
.venv/ (Poetry virtual environment)
```

## Phase 1 vs Phase 2 Files

### Phase 1 (Current)
✅ All core packages
✅ Basic assets
✅ Simple scheduling
✅ Documentation

### Phase 2 (Coming)
⏸️ Docker Compose files
⏸️ Evidence dashboard configs
⏸️ Data quality checks
⏸️ Multiple city support
⏸️ Dask worker setup

## File Naming Conventions

### Python Files
- **snake_case**: `parquet_handler.py`, `openmeteo.py`
- **Descriptive**: Name describes purpose

### Data Files
- **Partitioned**: `year=YYYY/month=MM/day=DD/`
- **Timestamped**: `data_YYYYMMDD_HHMMSS.parquet`

### Documentation
- **UPPERCASE.md**: Important guides
- **README.md**: Standard convention

## What NOT to Edit

### Never Edit
- `__pycache__/` - Python bytecode
- `poetry.lock` - Unless resolving conflicts
- `.venv/` - Virtual environment

### Rarely Edit
- `.gitignore` - Only to add exclusions
- `pyproject.toml` - Only when adding dependencies

### Edit as Needed
- `.env` - Your local configuration
- `services/dagster/*` - Pipeline logic
- `packages/*` - Business logic

## Directory Creation

Some directories are created automatically:

```python
# settings.py ensures these exist
data/raw/
data/staging/
data/marts/
data/warehouse/
```

Run the pipeline → Directories appear!

## Finding Files Quickly

### By Purpose

**Configuration**: `pyproject.toml`, `.env`, `settings.py`
**Orchestration**: `services/dagster/`
**Data Logic**: `packages/etl_core/`
**API Clients**: `packages/extractors/`
**Models**: `packages/data_models/`
**Documentation**: All `.md` files in root

### By Technology

**Dagster**: `services/dagster/`
**DuckDB**: `duckdb_handler.py`
**Parquet**: `parquet_handler.py`
**Pydantic**: `weather.py`, `settings.py`
**HTTP**: `openmeteo.py`

## File Size Reference

Most files are well-documented:
- Python files: 150-400 lines (with comments)
- Documentation: 200-600 lines
- Configuration: 50-150 lines

**Quality over quantity** - files are verbose for learning!

## Summary

✅ **14 Python files**: Core logic
✅ **6 Documentation files**: Guides
✅ **3 Config files**: Setup
✅ **Auto-generated**: Data and cache directories

**Total lines of code**: ~3,000 (including comments)
**Documentation lines**: ~2,500+

**You have everything needed for Phase 1!** 🎉
