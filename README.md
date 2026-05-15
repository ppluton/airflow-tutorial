# Apache Airflow Tutorial — Employee Data Pipeline

A hands-on tutorial project that walks through building a simple ETL pipeline with Apache Airflow 3.x, based on the official [Building a Simple Data Pipeline](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/pipeline.html) tutorial.

The pipeline downloads an employee CSV from GitHub, loads it into a PostgreSQL staging table, then deduplicates and upserts it into a clean final table — a textbook ETL flow you can run end-to-end on your laptop.

## 🎯 Goal

Learn the core building blocks of Airflow by shipping a real (if tiny) data pipeline:

- Schedule a DAG on a cron expression
- Mix SQL operators with Python tasks
- Use Hooks to talk to a database from Python
- Stage raw data, then upsert it idempotently into a target table

## 🏗️ Architecture

Airflow runs as five cooperating services orchestrated by Docker Compose:

```
                        ┌──────────────────────────┐
                        │     You (Browser)        │
                        │   http://localhost:8080  │
                        └────────────┬─────────────┘
                                     │ HTTP
                                     ▼
        ┌────────────────────────────────────────────────────┐
        │                  Airflow Webserver                 │
        │            (API server + UI, port 8080)            │
        └────────────────────────────────────────────────────┘
                                     │
                ┌────────────────────┼────────────────────┐
                ▼                    ▼                    ▼
     ┌────────────────────┐ ┌─────────────────┐ ┌──────────────────┐
     │   DAG Processor    │ │    Scheduler    │ │     Worker       │
     │ (parses DAG files) │ │ (queues tasks)  │ │ (executes tasks) │
     └────────┬───────────┘ └────────┬────────┘ └────────┬─────────┘
              │                      │                   │
              │                      │                   │
              ▼                      ▼                   ▼
        ┌─────────────────────────────────┐    ┌──────────────────┐
        │          PostgreSQL             │    │      Redis       │
        │ (Airflow metadata + your data)  │    │ (Celery broker)  │
        └─────────────────────────────────┘    └──────────────────┘
```

| Service        | Role                                                                |
|----------------|---------------------------------------------------------------------|
| **Webserver**  | Serves the UI and REST API on port 8080                             |
| **Scheduler**  | Watches DAGs and queues task instances when their time comes        |
| **Worker**     | Executes task instances pulled from the Celery queue                |
| **PostgreSQL** | Stores Airflow's metadata *and* the employee tables for this demo   |
| **Redis**      | Message broker between Scheduler and Workers (CeleryExecutor)       |

## 📋 Prerequisites

- [Docker](https://docs.docker.com/get-docker/) 20.10+
- [Docker Compose](https://docs.docker.com/compose/install/) v2+
- At least **4 GB of RAM** and **2 CPUs** allocated to Docker
- A browser

That's it — no local Python or Postgres needed.

## 🚀 Setup

### 1. Clone the project

```bash
git clone <your-repo-url> airflow-tutorial
cd airflow-tutorial
```

### 2. Create the folder structure

Already in the repo, but for reference:

```bash
mkdir -p dags logs plugins config
```

### 3. Set the Airflow user ID (Linux/macOS)

This prevents files written by containers from being owned by `root` on your host:

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
```

### 4. Initialize the metadata database

Run the one-shot init container (creates DB schema and the default `airflow` admin user):

```bash
docker compose up airflow-init
```

You should see a line like `User "airflow" created with role "Admin"` near the end.

### 5. Start all services

```bash
docker compose up -d
```

Wait ~30 seconds for everything to become healthy:

```bash
docker compose ps
```

All services should show `(healthy)`.

### 6. Open the UI

Go to [http://localhost:8080](http://localhost:8080) and log in with:

- **Username:** `airflow`
- **Password:** `airflow`

## 🔌 Configure the PostgreSQL connection

The DAG talks to Postgres through a connection named `tutorial_pg_conn`. Create it once:

1. In the Airflow UI, go to **Admin → Connections**.
2. Click the **+** button to add a new connection.
3. Fill in the form:

   | Field           | Value         |
   |-----------------|---------------|
   | Connection Id   | `tutorial_pg_conn` |
   | Connection Type | `Postgres`    |
   | Host            | `postgres`    |
   | Database        | `postgres`    |
   | Login           | `postgres`    |
   | Password        | `postgres`    |
   | Port            | `5432`        |

4. Click **Save**.

> Alternatively, from the CLI:
>
> ```bash
> docker compose exec airflow-scheduler airflow connections add 'tutorial_pg_conn' \
>   --conn-type 'postgres' \
>   --conn-host 'postgres' \
>   --conn-login 'postgres' \
>   --conn-password 'postgres' \
>   --conn-port '5432' \
>   --conn-schema 'postgres'
> ```

## 🧩 The DAG explained

The DAG lives in [dags/process_employees.py](dags/process_employees.py) and runs daily at midnight. It has **4 tasks** in this order:

```
create_employees_table       ┐
                             ├──► get_data ──► merge_data
create_employees_temp_table  ┘
```

### `create_employees_table` — SQLExecuteQueryOperator

Creates the **final** `employees` table if it doesn't exist. This is the clean, deduplicated target. `IF NOT EXISTS` makes the task idempotent — running the DAG many times is safe.

### `create_employees_temp_table` — SQLExecuteQueryOperator

Drops and recreates `employees_temp`, the **staging** table. We wipe it on every run because we want a clean landing zone for the raw CSV.

### `get_data` — Python task (`@task`)

1. Downloads `pipeline_example.csv` from the Apache Airflow GitHub repo.
2. Saves it to `/opt/airflow/dags/files/employees.csv` inside the container.
3. Uses a `PostgresHook` to open a connection and runs `COPY ... FROM STDIN` to bulk-load the CSV into `employees_temp`.

This is the **Extract + Load** step. Note how the Hook abstracts away the boilerplate of building a Postgres connection from scratch — it pulls credentials from the connection we configured in the UI.

### `merge_data` — Python task (`@task`)

Runs a SQL `INSERT ... ON CONFLICT DO UPDATE` (an **upsert**) that:

1. Selects distinct rows from `employees_temp`.
2. Inserts them into `employees`.
3. On primary-key conflict, updates the existing row with the new values.

This is the **Transform** step. Running it twice in a row is a no-op — the pipeline is idempotent end-to-end.

## ▶️ Trigger and monitor the DAG

1. In the UI, find **`process_employees`** in the DAGs list.
2. Toggle the switch on the left to **unpause** it.
3. Click the **▶️ Trigger DAG** button (top right of the DAG view).
4. Watch the **Grid** view — each task square turns green as it completes.
5. Click any task square → **Logs** to see what happened (great for debugging).

Check the data landed correctly:

```bash
docker compose exec postgres psql -U postgres -d postgres \
  -c 'SELECT COUNT(*) FROM employees;'
```

You should see the row count from the CSV.

## 📚 Key concepts learned

| Concept            | What it means here                                                                 |
|--------------------|------------------------------------------------------------------------------------|
| **ETL**            | Extract (CSV from GitHub) → Load (into staging) → Transform (dedupe + upsert)      |
| **DAG**            | A Directed Acyclic Graph — the "recipe" describing tasks and their dependencies    |
| **Operator**       | A reusable task template (e.g. `SQLExecuteQueryOperator` runs SQL)                 |
| **Hook**           | A typed client for an external system (e.g. `PostgresHook` wraps a DB connection)  |
| **Task / @task**   | A single unit of work; `@task` turns a Python function into a TaskFlow task        |
| **Staging table**  | A throwaway landing zone for raw data, kept separate from the clean target table   |
| **Upsert**         | "INSERT or UPDATE" — make the load idempotent so retries don't duplicate rows      |
| **Idempotency**    | Running the same task twice produces the same end state — the cornerstone of ETL   |

## 📁 Project structure

```
airflow-tutorial/
├── dags/
│   └── process_employees.py    # The pipeline DAG
├── logs/                       # Task logs (auto-generated, gitignored)
├── plugins/                    # Custom Airflow plugins (empty for this tutorial)
├── config/                     # Airflow config overrides (empty for this tutorial)
├── docker-compose.yaml         # 5-service stack definition
├── .env                        # AIRFLOW_UID for file ownership
└── README.md
```

## 🩺 Troubleshooting

**The DAG doesn't show up in the UI.**
The DAG processor rescans the `dags/` folder every 5 minutes by default. Either wait, or speed it up by adding to the `x-airflow-common.environment` block of `docker-compose.yaml`:

```yaml
AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL: 30
```

Then `docker compose up -d` to apply.

**A task fails with `connection tutorial_pg_conn not found`.**
You skipped the connection setup step. Create it via the UI or CLI as shown above.

**Stop everything and clean up:**

```bash
docker compose down -v   # -v also drops the Postgres volume
```

## 📖 Going further

- [Airflow Concepts](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/index.html)
- [TaskFlow API](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html)
- [Best practices for writing DAGs](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
