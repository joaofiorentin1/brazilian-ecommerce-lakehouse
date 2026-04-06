# Brazilian E-commerce Lakehouse

End-to-end batch data pipeline using the [Olist Brazilian E-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) with a Medallion architecture (Bronze → Silver → Gold).

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        ORCHESTRATION                            │
│                       Apache Airflow                            │
└────────────┬───────────────────────────────┬────────────────────┘
             │                               │
             ▼                               ▼
    ┌─────────────────┐             ┌─────────────────┐
    │  Ingestion DAG  │             │ Processing DAG  │
    │  CSV → Bronze   │             │  Spark Jobs     │
    └────────┬────────┘             └────────┬────────┘
             │                               │
             ▼                               ▼
    ┌─────────────────────────────────────────────────┐
    │                  MinIO (S3-compatible)           │
    │  ┌──────────┐   ┌──────────┐   ┌──────────┐    │
    │  │  Bronze  │──▶│  Silver  │──▶│   Gold   │    │
    │  │ Raw CSVs │   │  Delta   │   │  Delta   │    │
    │  └──────────┘   └──────────┘   └──────────┘    │
    └─────────────────────────────────────────────────┘
             │                               │
             ▼                               ▼
    ┌─────────────────┐             ┌─────────────────┐
    │   PySpark Jobs  │             │   dbt Models    │
    │  Clean+Enrich   │             │  Marts/Facts    │
    └─────────────────┘             └─────────────────┘
```

## Stack

| Layer | Technology |
|-------|-----------|
| Orchestration | Apache Airflow 2.9 |
| Processing | PySpark 3.5 + Delta Lake |
| Storage | MinIO (S3-compatible) |
| Modeling | dbt Core + PostgreSQL |
| Infra | Docker Compose |

## Prerequisites

- Docker & Docker Compose
- Python 3.11+
- Kaggle account (for dataset download)

## Getting Started

### 1. Clone and configure

```bash
git clone https://github.com/your-username/brazillian-ecommerce-lakehouse
cd brazillian-ecommerce-lakehouse
cp .env.example .env
```

### 2. Download the dataset

```bash
pip install kaggle
export KAGGLE_USERNAME=your_username
export KAGGLE_KEY=your_key
python scripts/download_dataset.py
```

### 3. Start the stack

```bash
docker compose up -d
```

Services:
- Airflow UI: http://localhost:8081 (admin/admin)
- MinIO Console: http://localhost:9001 (minio/minio123)
- Spark Master UI: http://localhost:8080
- PostgreSQL DW: localhost:5433

### 4. Run the pipeline

In the Airflow UI:
1. Enable and trigger `olist_bronze_ingestion`
2. After completion, trigger `olist_processing_pipeline`

### 5. Run dbt models

```bash
cd dbt
pip install dbt-postgres
dbt deps
dbt run
dbt test
dbt docs generate && dbt docs serve
```

## Project Structure

```
├── airflow/
│   └── dags/
│       ├── ingestion_dag.py      # Bronze ingestion
│       └── processing_dag.py     # Spark processing trigger
├── spark/
│   └── jobs/
│       ├── bronze_to_silver.py   # Cleaning & validation
│       └── silver_to_gold.py     # Aggregations
├── dbt/
│   └── models/
│       ├── staging/              # Raw source views
│       ├── intermediate/         # Business logic
│       └── marts/                # fct_orders, dim_customers
└── scripts/
    └── download_dataset.py
```

## Data Model (Gold Layer)

- **fct_orders**: one row per order with delivery metrics, totals, customer info
- **dim_customers**: customer segments (new, returning, loyal) with LTV
- **agg_revenue_by_state**: monthly revenue breakdown by Brazilian state
