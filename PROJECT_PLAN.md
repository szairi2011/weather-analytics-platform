# Weather Analytics Platform - Project Plan

**Last Updated**: November 4, 2025  
**Status**: Planning Phase

## Project Overview

Real-time weather data analytics pipeline with progressive complexity for learning modern data engineering practices.

## Tech Stack

| Component | Tool | Purpose |
|-----------|------|---------|
| **Orchestration** | Dagster | Asset lineage, scheduling, observability |
| **Compute** | Dask | Parallel API calls, dataframe operations |
| **Warehouse** | DuckDB | Fast OLAP queries on Parquet |
| **Storage** | Parquet | Columnar, compressed, partitioned |
| **BI** | Evidence | Markdown → dashboards |
| **Quality** | Great Expectations | Data validation rules |
| **Infra** | Docker + K8s | Containerization, orchestration |
| **Dependency** | Poetry | Python package management |
| **Linting** | Ruff + mypy | Fast formatting, type checking |
| **Testing** | pytest | Unit/integration tests |

## Architecture

```
weather-analytics-platform/
├── services/
│   ├── dagster/              # Orchestration hub
│   │   ├── assets/           # Data assets (sources, transforms, models)
│   │   ├── sensors/          # Event-driven triggers
│   │   ├── schedules/        # Cron-based jobs
│   │   ├── resources/        # API clients, DuckDB, Dask
│   │   ├── jobs/             # Asset materialization workflows
│   │   └── ops/              # Reusable operations
│   ├── dask-scheduler/       # Dask distributed coordinator
│   ├── dask-worker/          # Compute workers (scalable)
│   └── evidence/             # BI layer
├── packages/
│   ├── etl-core/             # Shared utilities
│   │   ├── config/           # Pydantic settings (env-based)
│   │   ├── clients/          # API wrappers (pluggable)
│   │   ├── storage/          # Parquet/DuckDB I/O
│   │   └── quality/          # Great Expectations / Soda
│   ├── data-models/          # Schemas & contracts
│   │   ├── raw/              # Landing zone models
│   │   ├── staging/          # Cleaned/validated
│   │   └── marts/            # Business-ready (star schema)
│   └── extractors/           # Weather API clients
│       ├── base.py           # Abstract extractor
│       ├── openmeteo.py      # Open-Meteo impl
│       └── openweather.py    # OpenWeather impl
├── data/
│   ├── raw/                  # Partitioned parquet (date/city)
│   ├── staging/              # Validated parquet
│   ├── marts/                # Analytical parquet
│   └── warehouse/            # DuckDB (OLAP queries)
├── infra/
│   ├── docker/
│   │   ├── dagster.Dockerfile
│   │   ├── dask.Dockerfile
│   │   └── evidence.Dockerfile
│   ├── k8s/
│   │   ├── helm/             # Helm charts
│   │   └── manifests/        # Raw k8s yamls
│   └── docker-compose.yml    # Local dev stack
├── tests/
│   ├── unit/
│   ├── integration/
│   └── e2e/
├── pyproject.toml            # Poetry monorepo
├── .env.example              # Config template
└── README.md
```

## Data Sources (100% Free)

### Primary: Open-Meteo (Recommended)
- **URL**: https://api.open-meteo.com/v1/forecast
- **Historical**: https://archive-api.open-meteo.com/v1/archive
- **Features**: No API key, unlimited calls, 80+ years historical data
- **Coverage**: Global, hourly granularity

### Secondary: OpenWeatherMap
- **URL**: https://api.openweathermap.org/data/2.5/weather
- **Limits**: 1,000 calls/day (free tier)
- **Features**: Current + 5-day forecast

### Tertiary: NOAA (US Government)
- **URL**: https://api.weather.gov
- **Features**: Unlimited, US-focused, decades of data

## Configuration Strategy

All APIs configurable via environment variables or YAML:

```python
# packages/etl-core/config/settings.py
class WeatherAPIConfig(BaseSettings):
    provider: str = "openmeteo"  # Swap: openweather, noaa
    base_url: str = "https://api.open-meteo.com/v1"
    api_key: str | None = None
    timeout: int = 30
    
    class Config:
        env_prefix = "WEATHER_API_"

class DagsterConfig(BaseSettings):
    schedule_interval: str = "0 */6 * * *"
    enable_sensors: bool = True
    
class StorageConfig(BaseSettings):
    parquet_base_path: str = "./data/raw"
    duckdb_path: str = "./data/warehouse/analytics.duckdb"
```

## Dagster Integration Features

### 1. Asset-Based Pipeline (Modern Approach)
```python
@asset(deps=[raw_weather_data])
def staging_weather(context, dask_client, duckdb_conn):
    """Clean and validate raw weather data"""
    # Lineage auto-tracked by Dagster
    pass

@asset(deps=[staging_weather])
def weather_metrics(context):
    """Calculate daily aggregations"""
    # Dagster UI shows full lineage graph
    pass
```

### 2. Orchestration Capabilities
- **Schedules**: `@schedule(cron="0 */6 * * *")` - Ingest every 6 hours
- **Sensors**: `@sensor` - Trigger on file arrival or API updates
- **Backfills**: Historical data loading with partition support
- **Asset checks**: Data quality gates (null checks, range validation)

### 3. Observability Built-In
- Asset materialization metadata (row counts, file sizes, processing time)
- Op/asset execution logs with context
- Run history & failure tracking with stack traces
- Data quality test results visualization
- Dagster UI for full pipeline visibility and debugging
- Asset dependency graph visualization

### 4. Resource Management
```python
@resource(config_schema={"api_url": str, "api_key": str})
def weather_api_client(context):
    """Configurable API client - swap providers without code changes"""
    return APIClient(context.resource_config)
```

## Implementation Phases

### Phase 1: Foundation (Week 1-2)
**Goal**: Basic working pipeline with observability

- [ ] Monorepo setup with Poetry
- [ ] Basic package structure (etl-core, extractors, data-models)
- [ ] Single weather API → Parquet → DuckDB
- [ ] Dagster asset (daily scheduled run)
- [ ] Docker Compose local stack (Dagster + Evidence)
- [ ] Evidence basic dashboard (single city)
- [ ] Pre-commit hooks (Ruff, mypy)
- [ ] Basic unit tests

**Deliverables**:
- Working pipeline for 1 city
- Dagster UI showing asset lineage
- Simple Evidence dashboard
- Docker Compose up and running

### Phase 2: Scale & Quality (Week 3-4)
**Goal**: Production-grade data quality and multi-source ingestion

- [ ] Multi-city ingestion (10-50 cities)
- [ ] Dask parallel API calls
- [ ] Data quality checks (Great Expectations)
- [ ] Partitioned Parquet storage (date/city)
- [ ] Incremental loads (only new data)
- [ ] SCD Type 2 for historical tracking
- [ ] Dagster sensors for monitoring failed runs
- [ ] Evidence multi-city comparison dashboard
- [ ] Integration tests

**Deliverables**:
- 50 cities ingested in parallel
- Data quality report in Dagster UI
- Historical change tracking
- Automated alerting on failures

### Phase 3: Advanced Analytics (Week 5-6)
**Goal**: Distributed compute and analytical capabilities

- [ ] Historical backfill (2020-present)
- [ ] Dask distributed cluster (1 scheduler + 3 workers)
- [ ] Aggregated data marts (daily/weekly/monthly)
- [ ] Star schema design (dim_location, dim_time, fact_weather)
- [ ] Kubernetes deployment (Minikube for local)
- [ ] Advanced Dagster asset checks
- [ ] Evidence advanced dashboards (trends, anomalies)
- [ ] Performance optimization (partition pruning)

**Deliverables**:
- 5 years of historical data loaded
- Distributed Dask cluster operational
- Optimized analytical queries (<1s)
- K8s deployment working locally

### Phase 4: Production-Ready (Week 7-8)
**Goal**: Enterprise-grade deployment and monitoring

- [ ] CI/CD pipeline (GitHub Actions)
- [ ] K8s Helm charts for all services
- [ ] Auto-scaling Dask workers (HPA)
- [ ] Comprehensive alerting (Dagster webhooks)
- [ ] Data lineage documentation
- [ ] Performance benchmarking
- [ ] E2E tests
- [ ] Production deployment guide

**Deliverables**:
- Fully automated CI/CD
- Production-ready Helm charts
- Monitoring & alerting setup
- Complete documentation

## Learning Objectives by Phase

### Phase 1
- Dagster basics (assets, resources, schedules)
- DuckDB fundamentals (SQL, Parquet integration)
- Docker Compose multi-service setup
- Evidence markdown-based analytics

### Phase 2
- Dask parallel processing patterns
- Data quality frameworks (Great Expectations)
- Parquet partitioning strategies
- Dagster sensors and observability

### Phase 3
- Dask distributed architecture
- Dimensional modeling (Kimball methodology)
- Kubernetes fundamentals
- Query optimization techniques

### Phase 4
- CI/CD for data pipelines
- Helm chart development
- Kubernetes auto-scaling
- Production monitoring practices

## Success Metrics

### Technical
- Pipeline runs successfully every 6 hours
- Data quality checks pass >99%
- Query performance <2s for dashboards
- Zero data loss during ingestion
- Automated recovery from failures

### Learning
- Understand Dagster asset-based architecture
- Master Dask distributed computing
- Proficient in DuckDB query optimization
- Deploy and manage K8s applications
- Implement production-grade monitoring

## Risk Mitigation

| Risk | Impact | Mitigation |
|------|--------|------------|
| API rate limits | High | Use Open-Meteo (unlimited), implement backoff |
| Data quality issues | Medium | Great Expectations validation gates |
| Storage growth | Low | Parquet compression, partitioning, retention policy |
| Complex K8s setup | Medium | Start with Docker Compose, gradual K8s adoption |
| Learning curve | Medium | Phased approach, incremental complexity |

## Future Enhancements (Post Phase 4)

- Machine learning forecasting models (Prophet, LSTM)
- Real-time streaming with Kafka
- dbt for SQL-based transformations
- Airflow comparison benchmarking
- Multi-region deployment
- Data mesh architecture patterns
- CDC (Change Data Capture) integration

## References & Documentation

- [Dagster Documentation](https://docs.dagster.io)
- [Dask Documentation](https://docs.dask.org)
- [DuckDB Documentation](https://duckdb.org/docs)
- [Evidence Documentation](https://docs.evidence.dev)
- [Open-Meteo API](https://open-meteo.com/en/docs)
- [Great Expectations](https://docs.greatexpectations.io)

---

**Notes**: 
- All configurations environment-driven (12-factor app principles)
- API providers swappable via config (openmeteo, openweather, noaa)
- Focus on observability and data quality from day 1
- Progressive complexity allows learning without overwhelm
