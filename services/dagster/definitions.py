"""
Dagster Definitions - Entry Point for the Pipeline

This module ties everything together and exposes it to Dagster.
Think of this as the "main" file that Dagster loads.

WHAT DAGSTER LOADS:
-------------------
When you run `dagster dev -f services/dagster/definitions.py`:
1. Dagster imports this file
2. Finds the `defs` variable (must be named 'defs')
3. Loads all assets, schedules, sensors, jobs, resources
4. Starts web UI and daemon

DEFINITIONS OBJECT:
-------------------
The `Definitions` object is the root of your Dagster code.
It declares everything Dagster needs to know about your pipeline.

Components:
- assets: Data products (our weather assets)
- schedules: Time-based triggers
- sensors: Event-based triggers (Phase 2)
- jobs: Collections of ops/assets
- resources: Shared services (API clients, databases)

VIEWING IN DAGSTER UI:
----------------------
1. Assets Tab: Shows all assets with their dependency graph
2. Jobs Tab: Shows defined jobs and their schedules
3. Runs Tab: Shows execution history
4. Overview: Shows schedules and sensors
5. Asset Lineage: Visual graph of data dependencies
"""

import sys
from pathlib import Path

# Add packages to Python path so imports work
# This allows: `from etl_core.config import ...`
project_root = Path(__file__).parent.parent.parent
packages_dir = project_root / "packages"
sys.path.insert(0, str(packages_dir))

from dagster import Definitions, load_assets_from_modules

# Import our assets
from services.dagster.assets import ingestion

# Import schedules and jobs
from services.dagster.schedules import (
    weather_ingestion_job,
    weather_ingestion_schedule,
)


# Load all assets from the ingestion module
# This automatically discovers @asset decorated functions
all_assets = load_assets_from_modules([ingestion])


# Define the Dagster repository
# This is what Dagster reads when starting up
defs = Definitions(
    assets=all_assets,
    jobs=[weather_ingestion_job],  # Explicit job definition for UI
    schedules=[weather_ingestion_schedule],
    # Future additions:
    # sensors=[...],  # Phase 2: Event-driven triggers
    # resources={...}, # Shared resources (Phase 2)
)


# UNDERSTANDING THE DAGSTER UI:
# ==============================
#
# After running: `dagster dev -f services/dagster/definitions.py`
# Open: http://localhost:3000
#
# 1. ASSETS TAB:
#    - Shows: raw_weather_data, weather_warehouse_table
#    - Graph: Visual dependency arrow
#    - Actions: Materialize button (click to run)
#    - Metadata: Row counts, file paths, statistics
#    - History: Past materializations with timestamps
#
# 2. ASSET DETAILS (Click an asset):
#    - Definition: Source code and description
#    - Partitions: Data slices (Phase 2)
#    - Checks: Data quality validations
#    - Lineage: Upstream/downstream dependencies
#    - Events: All materializations and observations
#
# 3. RUNS TAB:
#    - Lists: All pipeline executions
#    - Status: Success ✓, Failed ✗, In Progress ⏳
#    - Duration: How long each run took
#    - Logs: Detailed execution logs
#    - Steps: Individual asset executions
#
# 4. ASSET GRAPH VIEW:
#    - Visual: Boxes and arrows showing data flow
#    - Colors: Green (fresh), Yellow (stale), Gray (not materialized)
#    - Actions: Click asset → Materialize
#    - Selection: Multi-select assets to run together
#
# 5. OVERVIEW TAB:
#    - Schedules: weather_ingestion_schedule with ON/OFF toggle
#    - Next tick: When the schedule will next run
#    - Recent runs: Latest executions
#    - Daemon status: Shows if background daemon is running
#
# HOW TO RUN THE PIPELINE:
# =========================
#
# METHOD 1: Manual Materialization
# ---------------------------------
# 1. Go to Assets tab
# 2. Select weather_warehouse_table (auto-selects dependency)
# 3. Click "Materialize"
# 4. Watch real-time progress
# 5. Check metadata after completion
#
# METHOD 2: Schedule (Automated)
# -------------------------------
# 1. Go to Overview → Schedules
# 2. Find weather_ingestion_schedule
# 3. Toggle to ON
# 4. Wait for next scheduled tick (or click "Run now")
# 5. Monitor in Runs tab
#
# METHOD 3: Command Line
# ----------------------
# dagster asset materialize -f services/dagster/definitions.py \\
#     --select weather_warehouse_table
#
# OBSERVABILITY FEATURES:
# =======================
#
# Dagster provides rich observability out-of-the-box:
#
# 1. Asset Freshness:
#    - Shows when each asset was last updated
#    - Highlights stale data
#
# 2. Materialization Metadata:
#    - Row counts, file sizes, data statistics
#    - Custom metrics (temperature range, etc.)
#    - File paths and locations
#
# 3. Execution Logs:
#    - Structured logging with context
#    - Error stack traces
#    - Performance metrics
#
# 4. Lineage Tracking:
#    - Automatic dependency graph
#    - Impact analysis (what breaks if X fails)
#    - Change propagation visualization
#
# 5. Run History:
#    - Success/failure rates
#    - Execution duration trends
#    - Error patterns
#
# DATA QUALITY CHECKS (Phase 2):
# ================================
# Dagster Asset Checks allow validation:
# - @asset_check decorator
# - Checks shown alongside assets
# - Pass/fail status in UI
# - Block downstream on failures
#
# Example:
# @asset_check(asset=raw_weather_data)
# def check_temperature_range():
#     # Verify temperature is reasonable
#     return AssetCheckResult(passed=True)
