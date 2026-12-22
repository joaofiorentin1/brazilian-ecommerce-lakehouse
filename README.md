# Brazilian E-commerce Lakehouse

Pipeline de dados batch de ponta a ponta com o [dataset de e-commerce brasileiro da Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) e arquitetura Medallion (Bronze → Silver → Gold).

## Arquitetura

```
┌─────────────────────────────────────────────────────────────────┐
│                        ORQUESTRAÇÃO                             │
│                       Apache Airflow                            │
└────────────┬───────────────────────────────┬────────────────────┘
             │                               │
             ▼                               ▼
    ┌─────────────────┐             ┌─────────────────┐
    │  DAG Ingestão   │             │ DAG Processam.  │
    │  CSV → Bronze   │             │  Jobs Spark     │
    └────────┬────────┘             └────────┬────────┘
             │                               │
             ▼                               ▼
    ┌─────────────────────────────────────────────────┐
    │                  MinIO (compatível S3)           │
    │  ┌──────────┐   ┌──────────┐   ┌──────────┐    │
    │  │  Bronze  │──▶│  Silver  │──▶│   Gold   │    │
    │  │ CSV raw  │   │  Delta   │   │  Delta   │    │
    │  └──────────┘   └──────────┘   └──────────┘    │
    └─────────────────────────────────────────────────┘
             │                               │
             ▼                               ▼
    ┌─────────────────┐             ┌─────────────────┐
    │   Jobs PySpark  │             │   Models dbt    │
    │  Limpa+Enriq.   │             │  Marts/Fatos    │
    └─────────────────┘             └─────────────────┘
```

## Stack

| Camada | Tecnologia |
|-------|-----------|
| Orquestração | Apache Airflow 2.9 |
| Processamento | PySpark 3.5 + Delta Lake |
| Armazenamento | MinIO (compatível com S3) |
| Modelagem | dbt Core + PostgreSQL |
| Infra | Docker Compose |

## Pré-requisitos

- Docker e Docker Compose
- Python 3.11+
- Conta no Kaggle (para baixar o dataset)

## Primeiros passos

### 1. Clonar e configurar

```bash
git clone https://github.com/your-username/brazillian-ecommerce-lakehouse
cd brazillian-ecommerce-lakehouse
cp .env.example .env
```

### 2. Baixar o dataset

```bash
pip install kaggle
export KAGGLE_USERNAME=your_username
export KAGGLE_KEY=your_key
python scripts/download_dataset.py
```

### 3. Subir a stack

```bash
docker compose up -d
```

Serviços:
- Interface do Airflow: http://localhost:8081 (admin/admin)
- Console do MinIO: http://localhost:9001 (minio/minio123)
- Interface do Spark Master: http://localhost:8080
- DW PostgreSQL: localhost:5433

### 4. Executar o pipeline

Na interface do Airflow:
1. Ative e dispare `olist_bronze_ingestion`
2. Ao terminar, dispare `olist_processing_pipeline`

### 5. Executar os models do dbt

```bash
cd dbt
pip install dbt-postgres
dbt deps
dbt run
dbt test
dbt docs generate && dbt docs serve
```

## Estrutura do projeto

```
├── airflow/
│   └── dags/
│       ├── ingestion_dag.py      # Ingestão na Bronze
│       └── processing_dag.py     # Disparo do processamento Spark
├── spark/
│   └── jobs/
│       ├── bronze_to_silver.py   # Limpeza e validação
│       └── silver_to_gold.py     # Agregações
├── dbt/
│   └── models/
│       ├── staging/              # Views das fontes brutas
│       ├── intermediate/         # Lógica de negócio
│       └── marts/                # fct_orders, dim_customers
└── scripts/
    └── download_dataset.py
```

## Modelo de dados (camada Gold)

- **fct_orders**: uma linha por pedido, com métricas de entrega, totais e dados do cliente
- **dim_customers**: segmentos de clientes (novos, recorrentes, fiéis) com LTV
- **agg_revenue_by_state**: receita mensal por estado brasileiro
