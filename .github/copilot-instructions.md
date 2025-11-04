# GitHub Copilot Instructions for Weather Analytics Platform

## Project Overview
This is a **Weather Analytics Platform** - a progressive learning project for modern data engineering practices using Dagster, Dask, DuckDB, and Evidence.

**Current Phase**: Phase 1 (Foundation - Core pipeline complete)
**Project Type**: ETL/Data Engineering Learning Project
**Tech Stack**: Python 3.11+, Dagster, DuckDB, Parquet, Dask, Evidence

## Architecture

### Data Flow
```
Open-Meteo API → Dagster Asset (raw_weather_data) → Parquet (partitioned) 
→ Dagster Asset (weather_warehouse_table) → DuckDB → Evidence Dashboards
```

### Package Structure
- `packages/etl_core/`: Shared utilities (config, storage)
- `packages/extractors/`: API clients (Open-Meteo, etc.)
- `packages/data_models/`: Pydantic models for validation
- `services/dagster/`: Orchestration (assets, schedules, definitions)

## Key Concepts & Patterns

### 1. Dagster Assets (Not Tasks)
- Use `@asset` decorator for data products
- Declare dependencies with `deps=[...]`
- Return `MaterializeResult` with metadata
- Group assets: `group_name="ingestion"`, `group_name="warehouse"`
- Use `compute_kind` for technology icons

### 2. Configuration Management
- Pydantic Settings for type-safe config
- Environment-driven (`.env` file)
- Swappable providers via `WEATHER_API_PROVIDER`
- Access via `get_settings()` singleton

### 3. Storage Patterns
- **Parquet**: Date-partitioned (`year=YYYY/month=MM/day=DD/`)
- **DuckDB**: Embedded OLAP warehouse
- Handlers in `etl_core/storage/`

### 4. Error Handling
- Tenacity for retries with exponential backoff
- Async/await for HTTP requests
- Structured logging with loguru

## Code Style Guidelines

### Python Conventions
- Type hints everywhere
- Async functions for I/O operations
- Docstrings with purpose, args, returns, examples
- Use Pydantic for validation
- Snake_case for files and functions

### Dagster Conventions
- Assets represent data products, not functions
- Rich metadata in `MaterializeResult`
- Context logging: `context.log.info()`
- Descriptive asset names and docstrings

### Import Organization
```python
# Standard library
import asyncio
from datetime import datetime

# Third-party
import pandas as pd
from dagster import asset, MaterializeResult

# Local packages
from etl_core.config.settings import get_settings
from data_models.raw.weather import WeatherData
```

## Current Implementation Status

### ✅ Completed (Phase 1 - Core Pipeline)
- Poetry monorepo setup with proper package structure
- Configuration system (Pydantic Settings, environment-driven)
- Open-Meteo API client (async, retries, error handling)
- Parquet handler (date-partitioned storage)
- DuckDB handler (warehouse operations)
- Two Dagster assets with dependency lineage:
  - `raw_weather_data` (API → Parquet)
  - `weather_warehouse_table` (Parquet → DuckDB)
- Scheduling system (every 6 hours, configurable)
- Comprehensive documentation (7 guides)

### 🚧 Phase 1 Remaining Tasks
- Docker Compose setup (Dagster + Evidence)
- Dockerfiles for services
- Evidence basic dashboard (single city)
- Pre-commit hooks (Ruff, mypy)
- Basic unit tests

### 📋 Phase 2 Plan: Scale & Quality (Week 3-4)
**Goal**: Production-grade data quality and multi-source ingestion

**Features to Add**:
- Multi-city ingestion (10-50 cities in parallel)
- Dask parallel API calls
- Data quality checks with Great Expectations
- Partitioned Parquet storage (date AND city dimensions)
- Incremental loads (only new data)
- SCD Type 2 for historical tracking
- Dagster sensors for monitoring failed runs
- **Evidence multi-city comparison dashboard**
- Integration tests

**Deliverables**:
- 50 cities ingested in parallel
- Data quality report in Dagster UI
- Historical change tracking
- Automated alerting on failures
- Interactive Evidence dashboards comparing cities

### 📋 Phase 3 Plan: Advanced Analytics (Week 5-6)
**Goal**: Distributed compute and analytical capabilities

**Features to Add**:
- Historical backfill (2020-present)
- Dask distributed cluster (1 scheduler + 3 workers)
- Aggregated data marts (daily/weekly/monthly)
- Star schema design (dim_location, dim_time, fact_weather)
- Kubernetes deployment (Minikube for local)
- Advanced Dagster asset checks
- **Evidence advanced dashboards (trends, anomalies, forecasts)**
- Performance optimization (partition pruning)

**Deliverables**:
- 5 years of historical data loaded
- Distributed Dask cluster operational
- Optimized analytical queries (<1s)
- K8s deployment working locally
- Rich analytical dashboards with historical trends

### 📋 Phase 4 Plan: Production-Ready (Week 7-8)
**Goal**: Enterprise-grade deployment and monitoring

**Features to Add**:
- CI/CD pipeline (GitHub Actions)
- K8s Helm charts for all services
- Auto-scaling Dask workers (HPA)
- Comprehensive alerting (Dagster webhooks)
- Data lineage documentation
- Performance benchmarking
- E2E tests
- Production deployment guide

**Deliverables**:
- Fully automated CI/CD
- Production-ready Helm charts
- Monitoring & alerting setup
- Complete documentation

## Common Tasks & Patterns

### Adding a New Asset
```python
from dagster import asset, MaterializeResult, MetadataValue

@asset(
    deps=[upstream_asset],  # Dependencies
    group_name="category",
    compute_kind="technology",
    description="Clear description"
)
def new_asset(context):
    """Docstring explaining purpose"""
    context.log.info("Starting...")
    
    # Do work
    result = process_data()
    
    return MaterializeResult(
        metadata={
            "row_count": MetadataValue.int(len(result)),
            "summary": MetadataValue.md("..."),
        }
    )
```

### Adding Configuration
```python
# In etl_core/config/settings.py
class NewConfig(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="NEW_",
        case_sensitive=False
    )
    
    param: str = Field(default="value", description="...")
```

### API Client Pattern
```python
class NewAPIClient:
    def __init__(self, config: APIConfig):
        self.config = config
        self.client: httpx.AsyncClient | None = None
    
    async def __aenter__(self):
        self.client = httpx.AsyncClient(timeout=self.config.timeout)
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            await self.client.aclose()
    
    @retry(...)
    async def fetch_data(self):
        # Implementation
        pass
```

## Important Files

### Entry Points
- `services/dagster/definitions.py` - Dagster loads this
- `pyproject.toml` - Poetry dependencies
- `.env` - Local configuration

### Core Logic
- `services/dagster/assets/ingestion.py` - Pipeline assets
- `packages/etl_core/config/settings.py` - Configuration
- `packages/extractors/openmeteo.py` - API client

### Documentation
- `START_HERE.md` - Quick start guide
- `DAGSTER_GUIDE.md` - Dagster concepts
- `PROJECT_PLAN.md` - Full roadmap

## When Helping with Code

### For Dagster Assets
- Focus on declarative style (what, not how)
- Include rich metadata
- Use context logging
- Show dependency clearly
- Add comprehensive docstrings

### For Configuration
- Use Pydantic Settings
- Environment variables with `env_prefix`
- Type hints and Field descriptions
- Validation where appropriate

### For Storage Operations
- Use existing handlers (ParquetHandler, DuckDBHandler)
- Log operations with context
- Handle errors gracefully
- Return meaningful metadata

### For API Clients
- Async/await pattern
- Context manager (`__aenter__`/`__aexit__`)
- Tenacity retry decorator
- Structured error handling

## Testing Approach (Phase 2+)
- Unit tests for business logic
- Integration tests for storage
- E2E tests for full pipeline
- pytest fixtures for common setup

## Deployment Strategy
- Phase 1: Local development (current)
- Phase 2: Docker Compose
- Phase 3: Kubernetes (Minikube)
- Phase 4: Production (Helm charts)

## Data Sources
- **Primary**: Open-Meteo (free, no API key)
- **Alternative**: OpenWeatherMap (requires key)
- **Fallback**: NOAA (US government)

## Learning Philosophy
- Progressive complexity (Phase 1 → 4)
- Master basics before adding features
- Comprehensive documentation
- Real production patterns
- Focus on observability

## Debugging Tips
- Check Dagster UI logs first
- Verify `.env` configuration
- Test API client in isolation
- Query DuckDB directly for data issues
- Use `dagster asset materialize` CLI for testing

## Evidence BI Integration

### Phase 1 (Basic Dashboard)
**Single City View**:
- Current weather snapshot
- Temperature trend (last 24 hours)
- Basic metrics table (temp, humidity, wind)
- Last updated timestamp

**Evidence Files**:
```
services/evidence/
├── pages/
│   └── index.md              # Main dashboard
├── sources/
│   └── weather.duckdb.yaml   # DuckDB connection
└── .evidence/
    └── template/
```

**Example Dashboard Query**:
```sql
-- Latest weather observation
SELECT 
    timestamp,
    city_name,
    temperature,
    humidity,
    wind_speed,
    precipitation
FROM weather_raw
ORDER BY timestamp DESC
LIMIT 1
```

### Phase 2 (Multi-City Comparison)
**Features**:
- City selector dropdown
- Side-by-side city comparison
- Temperature distribution charts
- Weather condition breakdown (pie chart)
- Historical comparison (last 7 days)

**Dashboard Components**:
- Line charts for temperature trends
- Bar charts for precipitation
- Tables with sorting/filtering
- Interactive city selection

### Phase 3 (Advanced Analytics)
**Features**:
- Trend analysis with moving averages
- Anomaly detection visualization
- Forecast vs actual comparison
- Seasonal patterns (heatmaps)
- Geographic weather maps
- Custom date range selection

**Advanced Queries**:
- Window functions for trends
- Statistical aggregations
- Time-series analysis
- Dimensional drill-downs

## Docker & Deployment Strategy

### Phase 1: Docker Compose
**Services**:
- Dagster webserver + daemon
- Evidence dev server
- Shared volumes for data/warehouse

**docker-compose.yml structure**:
```yaml
services:
  dagster:
    build: ./infra/docker/dagster.Dockerfile
    ports: ["3000:3000"]
    volumes: ["./data:/app/data"]
  
  evidence:
    build: ./infra/docker/evidence.Dockerfile
    ports: ["8080:8080"]
    volumes: ["./data:/app/data"]
```

### Phase 3: Kubernetes
**Components**:
- Dagster deployment (webserver + daemon)
- Dask cluster (scheduler + workers)
- Evidence deployment
- PersistentVolumeClaims for data
- Services for network exposure

### Phase 4: Production
**Enhancements**:
- Helm charts with values files
- Horizontal Pod Autoscaling (HPA)
- Ingress controllers
- Secrets management
- Monitoring with Prometheus/Grafana

## Data Quality Checks (Phase 2+)

### Great Expectations Integration
**Check Types**:
- Schema validation (column types, presence)
- Data range checks (temperature bounds)
- Null value thresholds
- Uniqueness constraints
- Statistical distributions

**Dagster Integration**:
```python
from dagster import asset_check, AssetCheckResult

@asset_check(asset=raw_weather_data)
def check_temperature_range(context):
    """Validate temperature is within reasonable bounds"""
    df = read_parquet("weather")
    valid = df["temperature"].between(-50, 50).all()
    return AssetCheckResult(
        passed=valid,
        metadata={"invalid_count": (~valid).sum()}
    )
```

## Multi-City Ingestion Pattern (Phase 2)

### City Configuration
```python
# etl_core/config/cities.py
CITIES = [
    {"name": "New York", "lat": 40.7128, "lon": -74.0060},
    {"name": "London", "lat": 51.5074, "lon": -0.1278},
    {"name": "Tokyo", "lat": 35.6762, "lon": 139.6503},
    # ... 47 more cities
]
```

### Dask Parallel Processing
```python
import dask.bag as db

@asset
def multi_city_weather_data(context):
    """Fetch weather for multiple cities in parallel"""
    bag = db.from_sequence(CITIES)
    results = bag.map(fetch_weather_for_city).compute()
    return results
```

## Next Phase Priorities

### Immediate (Complete Phase 1)
1. Docker Compose setup
2. Evidence basic dashboard
3. Pre-commit hooks
4. Basic unit tests

### Phase 2 Priorities
1. Multi-city ingestion (10-50 cities)
2. Dask parallel processing
3. Great Expectations data quality
4. Evidence multi-city dashboard
5. Incremental loading strategy

### Phase 3 Priorities
1. Historical backfill (2020-present)
2. Dask distributed cluster
3. Star schema (dimensional modeling)
4. Evidence advanced analytics dashboards
5. Kubernetes deployment

### Phase 4 Priorities
1. CI/CD automation
2. Helm charts
3. Production monitoring
4. Auto-scaling
5. Complete deployment documentation

---

**Use this context to provide:**
- Consistent code style following established patterns
- Phase-aware suggestions (know what's implemented vs planned)
- Production-quality recommendations
- Clear explanations for learning
- Evidence dashboard query examples when relevant
- Dask patterns for parallel processing
- Data quality check templates
- Docker/K8s deployment guidance
