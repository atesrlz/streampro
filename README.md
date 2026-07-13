# StreamPro - Video Streaming Analytics Platform

A Databricks-based data lakehouse solution for analyzing video streaming platform user behavior, engagement metrics, and device performance using the medallion architecture.

## Overview

StreamPro processes streaming event data to provide actionable insights into:
- User engagement and retention patterns
- Video content performance by genre
- Device and app version compatibility issues
- Session-level watch time metrics

The project includes:
- **Data Pipeline** - Databricks notebooks implementing the medallion architecture (Bronze → Silver → Gold)
- **Analytics Queries** - SQL queries for business intelligence and reporting
- **API Integration** - Python modules for syncing data to external services (independent of Databricks, but uses the data model)

## Architecture

This project implements a **medallion architecture** with three data layers:

```
[Raw Data Sources]
        ↓
   [Bronze Layer] ← Raw data ingestion with metadata
        ↓
   [Silver Layer] ← Cleaned, validated, and enriched data
        ↓
    [Gold Layer] ← Business-level aggregates and dimensional models
        ↓
   [Analytics] ← Insights and reporting queries
```

### Data Flow

1. **Raw Files** → JSON events + CSV dimension tables
2. **Bronze** → Raw ingestion with audit columns (`ingestion_ts`, `source_file`)
3. **Silver** → Data quality, deduplication, and type casting
4. **Gold** → Fact and dimension tables for analytics

## Project Structure

```
streampro/
├── README.md
├── data/                          # Source data files
│   ├── events.jsonl              # Streaming event logs
│   ├── users.csv                 # User dimension
│   ├── videos.csv                # Video catalog
│   └── devices.csv               # Device catalog
│
├── notebooks/                     # Databricks data pipeline notebooks
│   ├── 00_setup.py               # Environment setup and schema creation
│   ├── 01_bronze.py              # Bronze layer ingestion
│   ├── 02_silver.py              # Silver layer transformations
│   ├── 03_gold.py                # Gold layer dimensional models
│   └── 04_analytics.py           # Business analytics queries
│
├── src/                           # External API integration (Python)
│   ├── api/
│   │   └── client                # HTTP client for external API calls
│   └── services/
│       └── last_watched_service  # Business logic for last watched video
│
├── scripts/                       # Orchestration scripts
│   └── send_last_watched         # Send last watched video to external API
│
└── docs/                          # API documentation
    └── last_watched_api.md       # External API contract and examples
```

## Data Model

### Bronze Layer
- `bronze_events` - Raw streaming events
- `bronze_users` - User data snapshot
- `bronze_videos` - Video catalog
- `bronze_devices` - Device specifications

### Silver Layer
- `silver_events` - Cleaned and validated events
- `silver_sessions` - Sessionized user activity
- `silver_device_catalog` - Enriched device information

### Gold Layer
- `dim_users` - User dimension (SCD Type 1)
- `dim_videos` - Video dimension with genre classification
- `fact_sessions` - Session-level metrics with engagement flags
- `fact_user_retention` - User retention analysis
- `fact_first_session_genres` - First session genre preferences

## Key Metrics

### 1. New User Engagement
**Metric:** Percentage of new users reaching ≥30 seconds watch time in first session

**Business Value:** Early engagement predictor for conversion and long-term retention

### 2. Genre-Driven Retention
**Metric:** Video genres correlated with second-session retention within 3 days

**Business Value:** Content strategy optimization - which genres drive users to return

### 3. Technical Health
**Metric:** Device OS / app version combinations with abnormally high drop-off (<10s watch)

**Business Value:** Identify technical issues affecting user experience

## External API Integration

The project includes Python modules for integrating StreamPro data with external services. These components are **not part of the Databricks pipeline** but rely on the data model to provide real-time updates to downstream systems.

### Last Watched Video API

**Purpose:** Sync the most recently watched video for each user to an external service.

**Components:**

* **API Client** (`src/api/client`) - HTTP client for calling external REST endpoints
  - Handles authentication (Bearer token)
  - Manages request/response lifecycle
  - Includes error handling and timeouts

* **Service Layer** (`src/services/last_watched_service`) - Business logic for querying the data lake
  - Reads from `streampro.silver.silver_events`
  - Uses window functions to identify last watched video per user
  - Returns clean DataFrame ready for API transmission

* **Orchestration Script** (`scripts/send_last_watched`) - Main execution script
  - Queries silver layer for latest user viewing state
  - Iterates through users and sends updates via API client
  - Includes logging for success/failure tracking
  - Can be scheduled as a Databricks Job or external cron

**Example Usage:**

```python
from src.api.client import LastWatchedApiClient
from src.services.last_watched_service import get_last_watched_per_user

# Initialize API client
client = LastWatchedApiClient(
    base_url="https://api.example.com",
    api_key="your-secret-token"
)

# Get latest viewing state from data lake
last_watched_df = get_last_watched_per_user(spark)

# Send updates to external API
for row in last_watched_df.collect():
    client.update_last_watched(
        user_id=row["user_id"],
        video_id=row["video_id"]
    )
```

**API Documentation:** See [docs/last_watched_api.md](docs/last_watched_api.md) for full endpoint specifications.

**Deployment Notes:**
- This code can run in a Databricks notebook or as a scheduled job
- Requires `requests` library: `%pip install requests`
- API credentials should be stored in Databricks Secrets
- Consider rate limiting and batch processing for large user bases

## Getting Started

### Prerequisites
- Databricks workspace with Unity Catalog enabled
- Serverless compute or cluster with DBR 14.0+
- Permissions to create catalogs, schemas, and volumes

### Setup Instructions

1. **Clone or upload this repository** to your Databricks workspace:
   ```
   /Workspace/Users/<your_email>/streampro/
   ```

2. **Run notebooks in sequence:**

   **Step 1: Environment Setup**
   ```
   notebooks/00_setup.py
   ```
   - Creates `streampro` catalog
   - Creates `bronze`, `silver`, `gold` schemas
   - Creates Unity Catalog volume at `streampro.default.raw`
   - Copies source data files to volume

   **Step 2: Bronze Layer Ingestion**
   ```
   notebooks/01_bronze.py
   ```
   - Loads raw data from volume
   - Adds audit columns (ingestion timestamp, source file path)
   - Writes to Delta tables in `streampro.bronze.*`

   **Step 3: Silver Layer Transformation**
   ```
   notebooks/02_silver.py
   ```
   - Cleans and validates data
   - Sessionizes events (session boundaries, watch time calculations)
   - Creates enriched tables in `streampro.silver.*`

   **Step 4: Gold Layer Dimensional Modeling**
   ```
   notebooks/03_gold.py
   ```
   - Builds dimension tables (`dim_users`, `dim_videos`)
   - Creates fact tables with business metrics
   - Computes retention and engagement flags

   **Step 5: Analytics Queries**
   ```
   notebooks/04_analytics.py
   ```
   - Executes business intelligence queries
   - Generates insights for stakeholders

## Usage Examples

### Query 1: New User Engagement Rate
```sql
SELECT
    ROUND(100.0 * SUM(CASE WHEN watched_30_seconds THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_new_users_30s
FROM streampro.gold.fact_sessions
WHERE session_number = 1;
```

### Query 2: Top Genres for Retention
```sql
SELECT
    fsg.genre,
    COUNT(DISTINCT fsg.user_id) AS users_watched_genre,
    ROUND(100.0 * SUM(CASE WHEN fr.retained_within_3_days THEN 1 ELSE 0 END) / COUNT(DISTINCT fsg.user_id), 2) AS retention_rate_pct
FROM streampro.gold.fact_first_session_genres fsg
LEFT JOIN streampro.gold.fact_user_retention fr ON fsg.user_id = fr.user_id
GROUP BY fsg.genre
ORDER BY retention_rate_pct DESC;
```

### Query 3: Device/App Drop-off Analysis
```sql
SELECT
    device_os,
    app_version,
    COUNT(*) AS session_count,
    ROUND(100.0 * SUM(CASE WHEN watched_10_seconds = FALSE THEN 1 ELSE 0 END) / COUNT(*), 2) AS dropoff_pct
FROM streampro.gold.fact_sessions
WHERE session_number = 1
GROUP BY device_os, app_version
ORDER BY dropoff_pct DESC;
```

## Technical Features

- **Delta Lake format** for ACID transactions and time travel
- **Unity Catalog volumes** for scalable file storage
- **Medallion architecture** for data quality and governance
- **Serverless compute** support for cost efficiency
- **Metadata tracking** with `_metadata.file_path` for lineage
- **Session analytics** with configurable timeout thresholds
- **Incremental processing** ready (can be extended for streaming)

## Data Quality & Governance

- **Audit columns** on all bronze tables (ingestion timestamp, source file)
- **Schema enforcement** via Delta Lake
- **Data validation** in silver layer (type casting, null handling)
- **Idempotent writes** using `mode("overwrite")` (can be changed to merge for incremental)

## Performance Considerations

- Tables use **Delta format** for optimized reads and writes
- **Partitioning strategy** can be added for large-scale data (e.g., by date)
- **Z-ordering** recommended for frequently filtered columns (e.g., `user_id`, `session_id`)
- **OPTIMIZE and VACUUM** commands should be run periodically

## Extending the Project

### Add More API Integrations
Follow the pattern established in `src/` and `scripts/`:
1. Create a new client in `src/api/` for the target API
2. Add business logic in `src/services/` to query the appropriate layer (bronze/silver/gold)
3. Create an orchestration script in `scripts/` to coordinate the process
4. Document the API contract in `docs/`

Examples of additional integrations:
- Push user churn predictions to a CRM system
- Send video performance metrics to a content recommendation engine
- Export device compatibility issues to a bug tracking system

### Add Streaming Ingestion
Replace batch reads with structured streaming:
```python
events_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .load("/Volumes/streampro/default/raw/events.jsonl")
)
```

### Add Data Quality Checks
Integrate with Databricks expectations or Great Expectations:
```python
from pyspark.sql.functions import col

events_validated = events_df.filter(
    (col("user_id").isNotNull()) &
    (col("timestamp").isNotNull()) &
    (col("event_name").isin(["session_start", "video_play", "video_pause", "video_stop"]))
)
```

### Schedule with Databricks Jobs
Create a multi-task job to run notebooks in sequence:
1. Task 1: Bronze ingestion (daily)
2. Task 2: Silver transformation (depends on Task 1)
3. Task 3: Gold aggregation (depends on Task 2)
4. Task 4: Analytics refresh (depends on Task 3)

## Contributing

When contributing:
1. Follow the medallion architecture pattern
2. Add audit columns to new bronze tables
3. Document data transformations in notebook markdown
4. Update this README with new metrics or tables

## License

[Specify your license here]

## Contact

For questions or support, contact [atesrlz@gmail.com]

---

**Built with Databricks** 🚀