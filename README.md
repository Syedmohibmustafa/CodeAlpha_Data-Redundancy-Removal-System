# Data Redundancy Removal System

This project implements a cloud-ingestion workflow that:

- identifies records as `redundant`, `false_positive`, or `unique`
- validates each new record against quality rules and existing database records
- blocks duplicate insertion into the database
- appends only unique and verified entries
- keeps an audit trail of all ingestion decisions

## Core Design

The system is implemented in `redundancy_system.py` with these stages:

1. **Normalization**
   - lowercase and trim text fields
   - sanitize phone numbers into digit-only format

2. **Validation**
   - required fields: `full_name`, `email`, `phone`
   - format checks for email and phone quality

3. **Redundancy Classification**
   - exact duplicate detection via SHA-256 fingerprint
   - fuzzy similarity validation using weighted scores:
     - name: 45%
     - email: 35%
     - phone: 20%
   - thresholds:
     - `>= 0.90`: redundant
     - `0.75 - 0.89`: false positive (near-match candidate)
     - `< 0.75`: unique

4. **Controlled Ingestion**
   - only `unique` + verified records are inserted into `data_entries`
   - every attempt is logged in `ingestion_audit`

## Run

```bash
python3 redundancy_system.py
```

This executes a small demo dataset and prints classification outcomes and final stats.

## Interactive CLI Input Flow

```bash
python3 redundancy_system.py --cli
```

This starts a prompt where you can enter records manually (`full_name`, `email`, `phone`, `source_id`).
Each entry is validated and classified immediately, and only unique verified records are inserted.

## .env Support

You can place your database URL in a `.env` file:

```env
DATABASE_URL=postgresql+psycopg2://user:pass@host:5432/dbname
```

Then run any mode normally:

```bash
python3 redundancy_system.py --cli
```

## CSV Bulk Import

Import many records from CSV:

```bash
python3 redundancy_system.py --csv data.csv
```

Required CSV headers:

- `full_name`
- `email`
- `phone`
- `source_id` (optional)

## Reset Database

Reset tables before running any mode:

```bash
python3 redundancy_system.py --reset-db
python3 redundancy_system.py --reset-db --cli
python3 redundancy_system.py --reset-db --csv data.csv
```

## Web UI

Run a simple browser-based UI:

```bash
python3 redundancy_system.py --web --host 127.0.0.1 --port 5000
```

Open: [http://127.0.0.1:5000](http://127.0.0.1:5000)

Includes:
- record input form
- live classification result
- current DB stats
- health endpoint: [http://127.0.0.1:5000/health](http://127.0.0.1:5000/health)

## Cloud Database Support (PostgreSQL/MySQL)

Install dependencies:

```bash
pip install -r requirements.txt
```

Use `DATABASE_URL` (or `--database-url`) to connect:

```bash
# PostgreSQL
python3 redundancy_system.py --database-url "postgresql+psycopg2://user:pass@host:5432/dbname"

# MySQL
python3 redundancy_system.py --database-url "mysql+pymysql://user:pass@host:3306/dbname"

# Interactive CLI with cloud DB
python3 redundancy_system.py --cli --database-url "postgresql+psycopg2://user:pass@host:5432/dbname"
```

If no URL is provided, the app defaults to SQLite:

```bash
sqlite:///cloud_data.db
```

## Storage Tables

- `data_entries`: unique, accepted records
- `ingestion_audit`: all decisions for traceability
