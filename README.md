# Chicago Taxi Trips Data Pipeline

End-to-end data pipeline for processing Chicago Taxi Trips data using Google BigQuery, dbt, and Apache Airflow.

## Project Overview

This project implements a modern data engineering pipeline that ingests, transforms, and orchestrates Chicago Taxi Trips data. The pipeline follows industry best practices for data engineering, including:

- **Automated Data Ingestion**: Idempotent loading of the last 90 days of data from BigQuery public datasets
- **Data Transformation**: Clean, standardized, and enriched data using dbt (Data Build Tool)
- **Data Marts**: Analytics-ready tables optimized for business intelligence and reporting
- **Data Quality**: Comprehensive testing strategy with schema tests and custom data quality checks
- **Orchestration**: End-to-end pipeline orchestration using Apache Airflow
- **Idempotency**: Safe to re-run without side effects

### Key Features

- ✅ Idempotent data loading (last 90 days, safe to re-run)
- ✅ Three-layer data architecture (Raw → Staging → Marts)
- ✅ Automated data quality checks
- ✅ Daily scheduled pipeline execution
- ✅ Free tier compatible (uses DDL operations)
- ✅ Comprehensive error handling and retry logic

## Architecture Overview

The pipeline follows a three-layer medallion architecture:

```
┌─────────────────────────────────────────────────────────────┐
│                    Public Dataset                           │
│  bigquery-public-data.chicago_taxi_trips.taxi_trips         │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                    RAW LAYER                                │
│  Dataset: raw                                               │
│  Table: taxi_trips_raw                                      │
│  Purpose: Store ingested data as-is from source             │
│  Location: US                                               │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                  STAGING LAYER                              │
│  Dataset: staging                                           │
│  Table: stg_taxi_trips                                      │
│  Purpose: Cleaned and standardized data                     │
│  Location: US                                               │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                    MARTS LAYER                              │
│  Dataset: marts                                             │
│  Tables:                                                    │
│    - mart_daily_performance                                 │
│    - mart_trip_analysis                                     │
│  Purpose: Analytics-ready tables for BI                     │
│  Location: US                                               │
└─────────────────────────────────────────────────────────────┘
```

### Data Flow

1. **Ingestion** (`ingest_taxi_data` DAG):
   - Fetches data from the last 90 days from the public dataset
   - Loads into `raw.taxi_trips_raw` table using `CREATE OR REPLACE TABLE`
   - Idempotent: safe to re-run without side effects

2. **Transformation** (dbt models):
   - **Staging**: Cleans raw data, filters invalid records, adds calculated fields
   - **Marts**: Creates aggregated analytics tables:
     - `mart_daily_performance`: Daily metrics by company and payment type
     - `mart_trip_analysis`: Trip-level analysis with time/distance categories

3. **Orchestration** (`taxi_data_pipeline` DAG):
   - Triggers ingestion DAG
   - Runs dbt models
   - Executes data quality tests

## Prerequisites

Before setting up the pipeline, ensure you have:

- **Python 3.10+** (tested with Python 3.12)
- **Google Cloud Platform account** (free tier sufficient)
- **GCP Project** with BigQuery API enabled
- **Service Account** with BigQuery permissions:
  - `BigQuery Data Editor`
  - `BigQuery Job User`
- **Git** (for cloning the repository)

## Setup Instructions

### Step 0: Clone the Repository

```bash
git clone <repository-url>
cd <project-directory>
```

**Note**: The dbt project (`taxi_transformations/`) is already included in the repository. No need to run `dbt init` - see Step 3.3 for package installation.

### Step 1: GCP Project Setup

1. **Create a Google Cloud Project**:
   - Go to [Google Cloud Console](https://console.cloud.google.com)
   - Create a new project or select an existing one
   - Note your project ID (e.g., `ypd-gg-123456`)

2. **Enable BigQuery API**:
   ```bash
   gcloud services enable bigquery.googleapis.com
   ```
   Or via Console: APIs & Services → Enable APIs → BigQuery API

3. **Create a Service Account**:
   - Navigate to IAM & Admin → Service Accounts
   - Click "Create Service Account"
   - Name: e.g. `data-pipeline-service-account`
   - Grant roles:
     - `BigQuery Data Editor`
     - `BigQuery Job User`
   - Click "Done"

4. **Create and Download JSON Key**:
   - Click on the service account you just created
   - Go to "Keys" tab → "Add Key" → "Create new key"
   - Select JSON format
   - Download the key file
   - **Important**: Save it securely and do NOT commit to git

5. **Place the key file** in the project root directory:


### Step 2: BigQuery Dataset Setup

Create the required datasets in BigQuery (all in **US** location for cost optimization, since the public dataset is located in this location):

**Option A: Using BigQuery Console** (Recommended)
1. Open [BigQuery Console](https://console.cloud.google.com/bigquery)
2. Select your project
3. Run the SQL from `setup/bigquery_setup.sql`

**Option B: Using bq CLI**
```bash
export PROJECT_ID="your-project-id"
bq mk --dataset --location=US --project_id=$PROJECT_ID raw
bq mk --dataset --location=US --project_id=$PROJECT_ID staging
bq mk --dataset --location=US --project_id=$PROJECT_ID marts
```

### Step 3: Local Environment Setup

1. **Create a Python virtual environment**:
   ```bash
   python3.12 -m venv venv
   source venv/bin/activate
   ```

2. **Install dependencies**:
   ```bash
   pip install -r requirements.txt
   ```
   
   **Note**: Includes Airflow 3.0+. Credentials are automatically generated on first run (see Step 7).

3. **Install dbt packages**:
   ```bash
   cd taxi_transformations
   dbt deps
   cd ..
   ```
   
   **Note**: The dbt project structure (`taxi_transformations/`) is already included in the repository with all models, macros, tests, and configuration files. You only need to install packages with `dbt deps` - no need to run `dbt init`.

### Step 4: Configure .env File (REQUIRED)

**⚠️ CRITICAL**: The `.env` file is **REQUIRED** and must be configured before running any DAGs. DAGs will fail with clear error messages if `.env` is missing or incomplete.

Create and configure your `.env` file:

```bash
cp .env.example .env
```

Edit `.env` and fill in **ALL** required values:
```bash
# REQUIRED - All three values must be set
GCP_PROJECT_ID=your-project-id
GOOGLE_APPLICATION_CREDENTIALS=/absolute/path/to/your/service-account-key.json
PROJECT_ROOT=/absolute/path/to/project
```

**Important**: 
- **ALL 3 values are REQUIRED** - DAGs will fail if any are missing
- Use **absolute paths** for file paths (e.g., `/absolute/path/to/project`)
- The `.env` file is automatically loaded by DAGs and scripts
- Do NOT commit `.env` to git (it's in `.gitignore`)
- If you see errors about missing `.env` or missing values, check your `.env` file configuration

### Step 5: Configure dbt and Project Files

1. **Create `~/.dbt/profiles.yml`**:
   ```bash
   mkdir -p ~/.dbt
   ```
   
   Edit `~/.dbt/profiles.yml`:
   ```yaml
   taxi_transformations:
     target: dev
     outputs:
       dev:
         type: bigquery
         method: service-account
         keyfile: /absolute/path/to/your/service-account-key.json  # From .env
         project: your-project-id  # From .env
         dataset: default  # Base dataset (can be any value, macro overrides it)
         location: US
         threads: 1
         timeout_seconds: 300
         priority: interactive
   ```
   
   **How it works automatically:**
   - The `generate_schema_name.sql` macro reads the `+schema` setting from `dbt_project.yml`
   - Models in `models/staging/` → automatically go to `staging` dataset
   - Models in `models/marts/` → automatically go to `marts` dataset
   
   **Usage:**
   ```bash
   dbt run --select staging.*    # Automatically uses 'staging' dataset
   dbt run --select marts.*      # Automatically uses 'marts' dataset
   dbt run                       # Runs all models in their respective datasets
   ```

2. **Update `taxi_transformations/models/staging/sources.yml`** (line ~6):
   ```yaml
   database: your-project-id  # Use same value as GCP_PROJECT_ID in .env
   ```

### Step 6: Configure Airflow GCP Connection

**⚠️ REQUIRED**: You MUST create the GCP connection before running any DAGs. DAGs will fail with `AirflowNotFoundException` if this connection is missing.

After starting Airflow (see Step 7), configure the GCP connection:

```bash
source venv/bin/activate
export AIRFLOW_HOME=$(pwd)/airflow
airflow connections add google_cloud_default \
  --conn-type google_cloud_platform \
  --conn-extra '{"key_path": "/absolute/path/to/your/service-account-key.json", "project": "your-project-id", "scope": "https://www.googleapis.com/auth/cloud-platform"}'
```

**Important**: 
- Replace `/absolute/path/to/your/service-account-key.json` with the value from `GOOGLE_APPLICATION_CREDENTIALS` in your `.env` file
- Replace `your-project-id` with the value from `GCP_PROJECT_ID` in your `.env` file
- This connection is stored in Airflow's database and persists until you delete it or reset the database

### Step 7: Start Airflow

Use the provided startup script:
```bash
./start_airflow.sh
```

**What the script does automatically:**
- Initializes Airflow database (if first run)
- Starts API server, dag-processor, and scheduler
- Loads environment variables from `.env` file

**Access Airflow UI**: http://localhost:8080

**Credentials**: Airflow automatically generates login credentials on first run. The username and password are stored in:
```
airflow/simple_auth_manager_passwords.json.generated
```

To view your credentials:
```bash
cat airflow/simple_auth_manager_passwords.json.generated
```

The file contains a JSON object with username as key and password as value (e.g., `{"admin": "your-generated-password"}`).

## How to Run the Pipeline

### Option 1: Run End-to-End Pipeline (Recommended)

The `taxi_data_pipeline` DAG orchestrates the complete pipeline:

1. **Start Airflow** (if not already running):
   ```bash
   ./start_airflow.sh
   ```

2. **Access Airflow UI**: http://localhost:8080

3. **Enable and trigger the DAG**:
   - Find `taxi_data_pipeline` in the DAG list
   - Toggle it ON (if disabled)
   - Click "Trigger DAG" to run manually

4. **Monitor execution**:
   - The DAG will:
     1. Trigger `ingest_taxi_data` DAG to load data
     2. Run dbt models (`dbt run`)
     3. Execute dbt tests (`dbt test`)

### Option 2: Run Individual Components

#### Run Data Ingestion Only

1. In Airflow UI, find `ingest_taxi_data` DAG
2. Toggle it ON and trigger manually
3. The DAG will:
   - Load last 90 days of data from public dataset
   - Store in `raw.taxi_trips_raw` table
   - Verify data was loaded successfully

#### Run dbt Models

```bash
cd taxi_transformations
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/your/service-account-key.json"
dbt run

## How to Run Tests

### Run All dbt Tests

```bash
cd taxi_transformations
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/your/service-account-key.json"
dbt test
```

### Run Tests for Specific Models

```bash
# Test staging models
dbt test --select staging.*

# Test marts models
dbt test --select marts.*

# Test specific model
dbt test --select stg_taxi_trips
```

### Run Custom Data Quality Tests

```bash
# Run custom tests only
dbt test --select test_type:singular
```

**Note**: Custom data quality tests (`assert_positive_fares` and `assert_reasonable_trip_duration`) are configured as warnings, so they won't fail the pipeline but will report data quality issues.

### Test dbt Compilation

```bash
# Validate SQL syntax
dbt compile
```

## Project Structure

```
project/
├── airflow/
│   ├── dags/
│   │   ├── ingest_taxi_data.py          # Data ingestion DAG
│   │   └── taxi_data_pipeline.py        # End-to-end pipeline DAG
├── taxi_transformations/                # dbt project
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_taxi_trips.sql       # Staging model
│   │   │   ├── stg_taxi_trips.yml       # Model tests & docs
│   │   │   └── sources.yml              # Source table definitions
│   │   └── marts/
│   │       ├── mart_daily_performance.sql
│   │       ├── mart_daily_performance.yml
│   │       ├── mart_trip_analysis.sql
│   │       └── mart_trip_analysis.yml
│   ├── tests/
│   │   ├── assert_positive_fares.sql    # Custom data quality test
│   │   └── assert_reasonable_trip_duration.sql
│   ├── macros/
│   │   └── generate_schema_name.sql     # Routes models to correct datasets automatically
│   ├── dbt_project.yml                  # dbt project configuration (sets +schema per folder)
│   └── packages.yml                     # dbt packages (dbt_utils)
├── setup/
│   └── bigquery_setup.sql               # Dataset creation script
├── requirements.txt                     # Python dependencies
├── start_airflow.sh                     # Airflow startup script
└── README.md                            # This file
```

## Data Source

- **Dataset**: `bigquery-public-data.chicago_taxi_trips.taxi_trips`
- **Documentation**: [Chicago Taxi Trips Dataset](https://console.cloud.google.com/marketplace/product/city-of-chicago-public-data/chicago-taxi-trips)
- **Size**: 200+ million records
- **Date Range**: Pipeline processes last 90 days (configurable)
- **Location**: US (public dataset)

## Key Tables

### Raw Layer

**`raw.taxi_trips_raw`**
- Purpose: Raw ingested data from public dataset
- Columns: All original columns from source
- Update Frequency: Daily (last 90 days)

### Staging Layer

**`staging.stg_taxi_trips`**
- Purpose: Cleaned and standardized taxi trips data
- Key Features:
  - Filters invalid records (null timestamps, negative values)
  - Adds calculated fields (dates, hours, speed, cost per mile, tip percentage)
- Update Frequency: Daily

### Marts Layer

**`marts.mart_daily_performance`**
- Purpose: Daily aggregated performance metrics by company and payment type
- Key Metrics:
  - Total trips, revenue, miles, hours
  - Average fare, trip distance, duration
  - Tip statistics
  - Unique taxis
  - Revenue per hour
- Update Frequency: Daily

**`marts.mart_trip_analysis`**
- Purpose: Trip-level analytical table with time and distance categories
- Key Features:
  - Time of day categories (Morning/Afternoon/Evening/Night)
  - Distance categories (Short/Medium/Long)
  - Day of week and weekend flags
  - Fare per mile calculations
- Update Frequency: Daily
