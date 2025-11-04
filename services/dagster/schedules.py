"""
Dagster Schedules - Automated Pipeline Triggers

Schedules enable automatic execution of assets at specified intervals.
Think of them as cron jobs for your data pipeline.

SCHEDULE CONCEPTS:
------------------
1. **Cron Expression**: Standard cron syntax for timing
   - "0 */6 * * *" = Every 6 hours at minute 0
   - "0 0 * * *" = Daily at midnight
   - "0 9 * * 1-5" = Weekdays at 9 AM

2. **Schedule vs Sensor**:
   - Schedules: Time-based triggers
   - Sensors: Event-based triggers (Phase 2)

3. **Execution Policy**:
   - Schedules run in the Dagster daemon process
   - Must enable daemon: `dagster dev` starts it automatically

HOW TO USE SCHEDULES:
---------------------
1. Define schedule with @schedule decorator
2. Reference in definitions.py
3. Turn on in Dagster UI → Overview → Schedules → Toggle ON

DAGSTER UI - SCHEDULE PAGE:
---------------------------
Navigate to "Overview" → "Schedules" to see:
- Schedule name and status (ON/OFF)
- Next tick time
- Last tick result
- Execution history
- Manual trigger button ("Run now")
"""

from dagster import DefaultScheduleStatus, ScheduleDefinition, define_asset_job

from services.dagster.assets.ingestion import raw_weather_data, weather_warehouse_table


# Define a job that materializes specific assets
# Jobs are collections of assets/ops that run together
weather_ingestion_job = define_asset_job(
    name="weather_ingestion_job",
    description="Fetch weather data and load into warehouse",
    selection=[raw_weather_data, weather_warehouse_table],  # Assets to materialize
)


# Define schedule for automatic execution
weather_ingestion_schedule = ScheduleDefinition(
    name="weather_ingestion_schedule",
    job=weather_ingestion_job,
    cron_schedule="0 */6 * * *",  # Every 6 hours at minute 0 (00:00, 06:00, 12:00, 18:00)
    execution_timezone="UTC",  # Always use UTC for consistency
    default_status=DefaultScheduleStatus.STOPPED,  # Start disabled (manual enable in UI)
    description="Ingest weather data every 6 hours",
)


# CRON SYNTAX EXAMPLES:
# =====================
# Format: minute hour day_of_month month day_of_week
#
# Common patterns:
# "0 */6 * * *"       - Every 6 hours
# "0 0 * * *"         - Daily at midnight
# "0 9 * * 1-5"       - Weekdays at 9 AM
# "*/15 * * * *"      - Every 15 minutes
# "0 0 * * 0"         - Weekly on Sunday at midnight
# "0 0 1 * *"         - Monthly on the 1st at midnight
# "0 6,12,18 * * *"   - At 6 AM, 12 PM, 6 PM daily
#
# ENABLING THE SCHEDULE:
# ======================
# 1. Start Dagster: `poetry run dagster dev`
# 2. Open UI: http://localhost:3000
# 3. Go to: Overview → Schedules
# 4. Find: "weather_ingestion_schedule"
# 5. Toggle: OFF → ON
# 6. Monitor: Check "Next tick" time
#
# MONITORING SCHEDULE EXECUTIONS:
# ================================
# - "Schedules" page shows next execution time
# - "Runs" page shows all executions (manual + scheduled)
# - Each run has full logs and metadata
# - Failed runs are highlighted with error details
#
# DEBUGGING SCHEDULES:
# ====================
# If schedule doesn't run:
# 1. Check daemon is running (Dagster UI shows daemon status)
# 2. Verify schedule is toggled ON
# 3. Check execution timezone matches your expectations
# 4. Review daemon logs for errors
# 5. Try manual trigger first (Run now button)
