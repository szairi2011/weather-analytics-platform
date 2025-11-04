# Weather Analytics Platform

> Real-time weather data ETL pipeline built with Dagster, Dask, DuckDB, and Evidence

## 🎯 Project Overview

This project demonstrates modern data engineering practices through a progressive weather analytics pipeline. Learn orchestration, distributed computing, data warehousing, and observability.

**Current Phase**: Phase 1 - Foundation

## 🏗️ Architecture

```
API (Open-Meteo) → Dagster Asset → Parquet → DuckDB → Evidence Dashboard
                      ↓
                  Observability & Lineage
```

## 📦 Tech Stack

- **Orchestration**: Dagster (asset-based lineage)
- **Compute**: Dask (distributed processing)
- **Warehouse**: DuckDB (embedded OLAP)
- **Storage**: Parquet (columnar format)
- **BI**: Evidence (markdown dashboards)
- **Containerization**: Docker + Docker Compose

## 🚀 Quick Start

### Prerequisites

- Python 3.11+
- Poetry ([installation guide](https://python-poetry.org/docs/#installation))
- Docker Desktop (for containerized deployment)

### Installation

```powershell
# 1. Install dependencies
poetry install

# 2. Activate virtual environment
poetry shell

# 3. Copy environment configuration
cp .env.example .env

# 4. Start services (Docker Compose)
docker-compose up -d
```

### Running Locally (Without Docker)

```powershell
# Start Dagster development server
poetry run dagster dev -f services/dagster/definitions.py

# Access Dagster UI: http://localhost:3000
```

## 🎓 Understanding the Pipeline

### Step 1: How Dagster Assets Work

**Assets** are the core concept in Dagster. Think of them as data products with:
- **Inputs**: Dependencies on other assets
- **Outputs**: Materialized data (files, tables, etc.)
- **Lineage**: Automatic tracking of what depends on what

```python
@asset
def raw_weather_data():
    """Fetch weather from API → Save to Parquet"""
    # Dagster tracks when this runs and what it produces
    pass

@asset(deps=[raw_weather_data])  # ← Dependency declaration
def weather_warehouse():
    """Load Parquet → DuckDB table"""
    # Dagster knows this needs raw_weather_data first
    pass
```

**Dagster UI will show**:
- Visual graph of asset dependencies
- When each asset was last materialized
- Execution logs and metadata
- Data lineage across your pipeline

### Step 2: Triggering the Pipeline

**Manual Trigger** (Development):
1. Open Dagster UI: `http://localhost:3000`
2. Navigate to **Assets** tab
3. Select `weather_warehouse` (will include dependencies)
4. Click **Materialize** button

**Scheduled Trigger** (Production):
- Configured via `@schedule` decorator
- Runs automatically every 6 hours
- Enable in Dagster UI → **Overview** → Toggle schedule

### Step 3: Observability Features

**What you'll see in Dagster UI**:

1. **Asset Graph**: Visual representation of data flow
2. **Run History**: Every execution with success/failure status
3. **Metadata**: Row counts, file sizes, processing time
4. **Logs**: Detailed execution logs per operation
5. **Data Quality**: Check results (when implemented)

## 📁 Project Structure

```
weather-analytics-platform/
├── packages/                # Reusable Python packages
│   ├── etl_core/           # Core utilities (config, storage)
│   ├── extractors/         # API clients (weather providers)
│   └── data_models/        # Pydantic schemas
├── services/
│   ├── dagster/            # Orchestration code
│   │   ├── assets/         # Data assets
│   │   ├── resources/      # Configurable dependencies
│   │   ├── schedules/      # Automated triggers
│   │   └── definitions.py  # Dagster entry point
│   └── evidence/           # BI dashboards
├── data/                   # Local data storage
│   ├── raw/                # Parquet files (partitioned)
│   └── warehouse/          # DuckDB database
├── infra/
│   └── docker/             # Dockerfiles
├── tests/                  # Test suite
├── pyproject.toml          # Poetry dependencies
└── docker-compose.yml      # Local stack definition
```

## 🔧 Configuration

All settings are environment-driven (see `.env.example`):

```env
# Weather API
WEATHER_API_PROVIDER=openmeteo
WEATHER_API_BASE_URL=https://api.open-meteo.com/v1
WEATHER_API_TIMEOUT=30

# Storage
STORAGE_PARQUET_BASE_PATH=./data/raw
STORAGE_DUCKDB_PATH=./data/warehouse/analytics.duckdb

# Dagster
DAGSTER_SCHEDULE_INTERVAL=0 */6 * * *  # Every 6 hours
```

## 📊 Accessing Dashboards

### Dagster UI
- **URL**: http://localhost:3000
- **Features**: Asset graph, runs, logs, schedules

### Evidence Dashboard (Coming in Phase 1)
- **URL**: http://localhost:8080
- **Features**: Weather metrics, trends, comparisons

## 🧪 Development Workflow

```powershell
# Run tests
poetry run pytest

# Format code
poetry run ruff format .

# Type checking
poetry run mypy packages/

# Run pre-commit checks
poetry run pre-commit run --all-files
```

## 📖 Learning Path

### Phase 1 Concepts (Current)

1. **Dagster Asset-Based Architecture**
   - Declarative data pipelines
   - Automatic lineage tracking
   - Asset dependencies

2. **Configuration Management**
   - Pydantic Settings for type-safe config
   - Environment-based configuration
   - Swappable API providers

3. **Data Storage Patterns**
   - Parquet for efficient columnar storage
   - DuckDB for analytical queries
   - Partitioning strategies

4. **Observability**
   - Execution metadata logging
   - Run history tracking
   - Visual pipeline monitoring

### Coming in Phase 2

- Dask parallel processing
- Data quality validation
- Multi-city ingestion
- Incremental loads

## 🐛 Troubleshooting

**Dagster UI not loading?**
```powershell
# Check if process is running
poetry run dagster dev -f services/dagster/definitions.py
```

**Module import errors?**
```powershell
# Reinstall in editable mode
poetry install
```

**Docker Compose issues?**
```powershell
# Check logs
docker-compose logs -f dagster

# Rebuild containers
docker-compose up --build
```

## 📚 Resources

- [Dagster Asset Tutorial](https://docs.dagster.io/concepts/assets/software-defined-assets)
- [DuckDB Parquet Integration](https://duckdb.org/docs/data/parquet)
- [Open-Meteo API Docs](https://open-meteo.com/en/docs)
- [Project Plan](./PROJECT_PLAN.md) - Detailed phases and roadmap

## 🤝 Contributing

This is a learning project. See `PROJECT_PLAN.md` for implementation phases.

## 📄 License

MIT License - Feel free to use for learning purposes
