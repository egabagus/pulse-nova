# Pulse Nova 🌌

Pulse Nova is an automated ETL (Extract, Transform, Load) pipeline designed to ingest transactional data from a **MySQL** database, perform necessary schema mapping and cleaning, and load it into a **ClickHouse** analytical database for high-performance querying and reporting.

The orchestration and scheduling of this pipeline are powered by **Apache Airflow**.

---

## 🏗️ Architecture Overview

The ETL process runs daily on a schedule using a modular DAG layout in Apache Airflow.

```mermaid
graph LR
    subgraph Source ["Sources"]
        MySQL[(MySQL ERP)]
        MinIO[(MinIO / S3)]
    end

    subgraph Orchestrator ["Orchestrator (Apache Airflow)"]
        Fetch[Extract: Fetch changes / files] --> Transform[Transform: Map & Clean with Pandas]
        Transform --> Load[Load: Bulk Insert]
    end

    subgraph Target ["Target"]
        ClickHouse[(ClickHouse Data Warehouse)]
    end

    MySQL --> Fetch
    MinIO --> Fetch
    Load --> ClickHouse
```

1. **Extract**: Airflow tasks execute daily incremental queries against the MySQL source database using `MySqlHook`, or fetch raw CSV files from local MinIO S3 storage using `S3Hook`.
2. **Transform**: Extracted database rows or CSV contents are structured into a `pandas.DataFrame` where missing fields are handled (e.g. converting `NaN` to fallback values/dates) and schema mappings (like integer-to-string Enum expansions) are applied.
3. **Load**: The cleaned dataset is loaded into ClickHouse using the native `clickhouse-connect` HTTP client for high-performance bulk inserts.

---

## 🛠️ Technology Stack

- **Orchestration**: [Apache Airflow 3.1.8](https://airflow.apache.org/) (configured with `CeleryExecutor`, PostgreSQL metadata database, and Redis broker).
- **Source Database / Storage**: MySQL (configured via the connection ID `mysql-connection`) and MinIO / S3 (configured via the connection ID `s3-connection`).
- **Target Database**: [ClickHouse Server](https://clickhouse.com/) (configured via the connection ID `clickhouse-connection`).
- **ETL Libraries**: `pandas` for transformations and `clickhouse-connect` for loading data.
- **Infrastructure**: Containerized using Docker and Docker Compose.

---

## 📂 Project Structure

```text
├── README.md               # Project documentation
├── Dockerfile              # Custom Airflow image definition installing clickhouse-connect
├── docker-compose.yaml     # Apache Airflow cluster setup (Celery, Redis, Postgres)
├── config/                 # Airflow configuration files
│   └── airflow.cfg
├── clickhouse/             # ClickHouse container configuration
│   ├── docker-compose.yaml # Local ClickHouse database stack
│   └── default-user.xml    # ClickHouse user configuration
├── dags/                   # ETL pipelines (DAGs)
├── plugins/                # Custom Airflow plugins (if any)
└── requirements.txt        # Python dependency requirements
```

---

## 🚀 Getting Started

### 📋 Prerequisites

Ensure you have the following installed on your machine:
- [Docker](https://docs.docker.com/get-docker/) & [Docker Compose V2](https://docs.docker.com/compose/)

---

### 🟢 Running the Stack

#### 1. Start ClickHouse
Start the local ClickHouse instance first:
```bash
cd clickhouse
docker compose up -d
```
This launches ClickHouse exposing the HTTP interface on port `8123` and the native TCP client on port `9000`.

#### 2. Start Apache Airflow
Navigate back to the project root directory and initialize/start the Airflow stack:
```bash
# Initialize database migrations and create default admin credentials
docker compose up airflow-init

# Start all Airflow services (Webserver/API, Scheduler, Worker, Redis, Postgres)
docker compose up -d
```

Access the Airflow UI by opening your browser to [http://localhost:8080](http://localhost:8080) (Default credentials: `airflow` / `airflow`).

---

### ⚙️ Connection Configuration

To run the pipelines successfully, configure the following connections in the Airflow UI under **Admin** ➔ **Connections**:

1. **MySQL Connection (`mysql-connection`)**:
   - **Connection Type**: `MySQL`
   - **Host / Schema / Login / Password**: Corresponding to your MySQL source.

2. **ClickHouse Connection (`clickhouse-connection`)**:
   - **Connection Type**: `Generic` or `HTTP`
   - **Host**: Host IP or service name (e.g. `host.docker.internal` or container name if on the same network).
   - **Port**: `8123`
   - **Login**: `default`
   - **Password**: (As set in `clickhouse/default-user.xml`)

3. **S3/MinIO Connection (`s3-connection`)**:
   - **Connection Type**: `Amazon Web Services`
   - **Extra**: `{"endpoint_url": "http://host.docker.internal:9001", "aws_access_key_id": "herd", "aws_secret_access_key": "secretkey", "region_name": "us-east-1"}`
