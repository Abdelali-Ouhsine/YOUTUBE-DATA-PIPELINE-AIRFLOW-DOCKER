# 🎬 YOUTUBE-DATA-PIPELINE-AIRFLOW-DOCKER

> A production-grade ELT pipeline that extracts data from the YouTube Data API v3, loads it into a PostgreSQL Data Warehouse, and orchestrates all transformations with Apache Airflow — fully containerized with Docker.

---

## 📌 Overview

In real Data Engineering environments, pipelines can't live as simple local Python scripts. They need to be **industrialized** to guarantee portability, reproducibility, automation, and scalability.

This project simulates a real-world Data Engineering architecture where:

- Data is **extracted** from the YouTube Data API v3
- Raw data is **loaded** into a PostgreSQL staging layer
- Data is **transformed** within the warehouse (ELT model)
- The entire workflow is **orchestrated** by Apache Airflow
- Everything runs inside a **Dockerized** multi-container environment

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    Docker Compose                        │
│                                                          │
│  ┌──────────────┐   ┌──────────────┐  ┌──────────────┐  │
│  │   Airflow    │   │  PostgreSQL  │  │    Redis     │  │
│  │  Webserver   │   │              │  │   (Broker)   │  │
│  │  Scheduler   │◄──►  metadata DB │  │              │  │
│  │   Worker     │   │  Data Warehouse◄─┤              │  │
│  └──────┬───────┘   └──────────────┘  └──────────────┘  │
│         │                                                 │
└─────────┼───────────────────────────────────────────────┘
          │
          ▼
   YouTube Data API v3
```

**Data Warehouse layers:**

```
PostgreSQL
├── staging   ← raw data from the API
└── core      ← cleaned, transformed, analytics-ready data
```

**DAG task flow:**

```
extract_youtube_api >> load_staging >> transform_data >> load_core
```

---

## 🛠️ Tech Stack

| Tool | Role |
|---|---|
| **Docker / Docker Compose** | Containerization & service orchestration |
| **Apache Airflow (CeleryExecutor)** | Workflow orchestration |
| **PostgreSQL** | Data Warehouse (staging + core layers) |
| **Redis** | Message broker between Airflow scheduler and workers |
| **Python** | ETL logic, API calls, SQL execution |
| **psycopg2 / PostgresHook** | PostgreSQL connectivity from Airflow |
| **YouTube Data API v3** | Data source |
| **DBeaver** | SQL exploration and data analysis |

---

## 📁 Project Structure

```
YOUTUBE-DATA-PIPELINE-AIRFLOW-DOCKER/
├── dags/                   # Airflow DAG definitions
│   └── youtube_pipeline.py
├── include/                # Helpers: SQL scripts, API clients, transformers
│   ├── sql/
│   │   ├── staging/
│   │   └── core/
│   └── youtube_client.py
├── data/                   # Local data artifacts (gitignored)
├── logs/                   # Airflow task logs (gitignored)
├── tests/                  # Unit and integration tests
├── Dockerfile              # Custom Airflow image
├── docker-compose.yml      # Multi-container service definitions
├── requirements.txt        # Python dependencies
├── .env.example            # Environment variable template (no secrets)
├── .env                    # ← YOUR secrets (gitignored)
└── README.md
```

---

## ⚙️ Setup & Installation

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- A [YouTube Data API v3](https://console.cloud.google.com/) key

### 1. Clone the repository

```bash
git clone https://github.com/<your-username>/YOUTUBE-DATA-PIPELINE-AIRFLOW-DOCKER.git
cd YOUTUBE-DATA-PIPELINE-AIRFLOW-DOCKER
```

### 2. Configure environment variables

```bash
cp .env.example .env
```

Edit `.env` and fill in your credentials:

```env
# YouTube API
YOUTUBE_API_KEY=your_youtube_api_key_here

# PostgreSQL — Data Warehouse
DW_POSTGRES_USER=your_dw_user
DW_POSTGRES_PASSWORD=your_dw_password
DW_POSTGRES_DB=youtube_dw
DW_POSTGRES_PORT=5432

# Airflow
AIRFLOW_UID=50000
AIRFLOW__CORE__FERNET_KEY=your_fernet_key_here
```

> ⚠️ Never commit `.env` to version control. It is listed in `.gitignore`.

### 3. Build and start all services

```bash
docker-compose up --build
```

This spins up:
- Airflow Webserver → [http://localhost:8080](http://localhost:8080)
- Airflow Scheduler
- Airflow Worker (Celery)
- PostgreSQL (metadata DB + Data Warehouse)
- Redis

### 4. Access the Airflow UI

Open [http://localhost:8080](http://localhost:8080) in your browser.

Default credentials (change in production):
- **Username:** `airflow`
- **Password:** `airflow`

### 5. Trigger the pipeline

Enable and trigger the `youtube_pipeline` DAG from the Airflow UI, or via CLI:

```bash
docker-compose exec airflow-webserver airflow dags trigger youtube_pipeline
```

---

## 🔄 Pipeline Details

### Extraction
Calls the YouTube Data API v3 to retrieve video metadata (title, duration, views, likes, comments, publication date, etc.).

### Staging Load
Inserts raw API responses into the `staging` schema of the PostgreSQL Data Warehouse with no transformation.

### Transformation (ELT in PostgreSQL)
- Converts ISO 8601 durations → human-readable format using `timedelta`
- Classifies videos: `video_type = 'shorts'` or `'normal'` based on duration
- Refreshes dynamic metrics: views, likes, comment counts
- Removes obsolete records (data drift management)
- Applies upsert logic (insert new + update existing)

### Core Load
Writes clean, analytics-ready data into the `core` schema for BI consumption.

---

## 🗄️ Data Warehouse Schema (simplified)

**staging.youtube_videos**

| Column | Type | Description |
|---|---|---|
| video_id | VARCHAR PK | Unique YouTube video ID |
| title | TEXT | Video title |
| published_at | TIMESTAMP | Publication datetime |
| duration_iso | VARCHAR | Raw ISO 8601 duration |
| view_count | BIGINT | Raw view count |
| like_count | BIGINT | Raw like count |
| comment_count | BIGINT | Raw comment count |
| ingested_at | TIMESTAMP | Load timestamp |

**core.youtube_videos**

| Column | Type | Description |
|---|---|---|
| video_id | VARCHAR PK | Unique YouTube video ID |
| title | TEXT | Video title |
| published_at | TIMESTAMP | Publication datetime |
| duration | INTERVAL | Human-readable duration |
| video_type | VARCHAR | `shorts` or `normal` |
| view_count | BIGINT | Latest view count |
| like_count | BIGINT | Latest like count |
| comment_count | BIGINT | Latest comment count |
| updated_at | TIMESTAMP | Last upsert timestamp |

---

## 🧪 Running Tests

```bash
docker-compose exec airflow-webserver pytest tests/
```

---

## 🛑 Stopping the Project

```bash
docker-compose down          # Stop containers
docker-compose down -v       # Stop containers and remove volumes
```

---

## 🔐 Security Notes

- All sensitive credentials (API keys, DB passwords) are stored in `.env` and never hardcoded
- `.env` is excluded from version control via `.gitignore`
- Use a secrets manager (e.g. AWS Secrets Manager, HashiCorp Vault) in production deployments

---

## 📅 Project Info

| | |
|---|---|
| **Duration** | 5 days |
| **Period** | May 11 – May 15, 2026 |
| **Mode** | Individual |

---

## 📄 License

This project is for educational purposes.
