
Financial Data Ingestion Pipeline (Alpha Vantage → SQLite)
Overview

This project implements a production-minded financial data ingestion pipeline using Python.

It extracts daily stock market time-series data from the Alpha Vantage REST API, transforms and validates the data, and loads it into a relational SQLite database with incremental loading and structured run logging.

The pipeline is designed to be:

Idempotent

Reproducible

Rate-limit aware

Incremental

Operationally observable

Alpha Vantage API
        │
        ▼
Extract (requests)
        │
        ▼
Transform (pandas)
        │
        ▼
Incremental Filter (max(date) per symbol)
        │
        ▼
Load (SQLite upsert)
        │
        ├── data/prices.db
        ├── data/<SYMBOL>_daily.csv
        └── data/run_log.csv

Features
Extraction

Pulls daily stock time-series data via REST API

Handles API errors

Handles rate limiting (free tier safe)

Transformation

Converts string values to numeric types

Normalizes date formats

Sorts chronologically

Drops invalid rows

Loading

Stores records in SQLite database (prices.db)

Uses PRIMARY KEY (symbol, date)

Uses ON CONFLICT DO UPDATE for upsert behavior

Prevents duplicate records

Incremental Loading

Queries latest date per symbol

Only inserts new rows

Logs NOOP when no new data exists

Operational Logging

Logs each symbol per run

Records:

UTC timestamp

symbol

SUCCESS / FAIL / NOOP

rows_upserted

error messages

Appends to run_log.csv

Export Layer

verify_db.py validates row counts and date ranges

export_all_symbols.py exports combined warehouse-style dataset

Features
Extraction

Pulls daily stock time-series data via REST API

Handles API errors

Handles rate limiting (free tier safe)

Transformation

Converts string values to numeric types

Normalizes date formats

Sorts chronologically

Drops invalid rows

Loading

Stores records in SQLite database (prices.db)

Uses PRIMARY KEY (symbol, date)

Uses ON CONFLICT DO UPDATE for upsert behavior

Prevents duplicate records

Incremental Loading

Queries latest date per symbol

Only inserts new rows

Logs NOOP when no new data exists

Operational Logging

Logs each symbol per run

Records:

UTC timestamp

symbol

SUCCESS / FAIL / NOOP

rows_upserted

error messages

Appends to run_log.csv

Export Layer

verify_db.py validates row counts and date ranges

export_all_symbols.py exports combined warehouse-style dataset

Tech Stack

Python 3.x

requests

pandas

sqlite3

python-dotenv

CSV logging

Virtual environments

Setup Instructions

1 Clone repository

git clone <your-repo-url>
cd <repo-folder>

2 Create virtual environment

python -m venv .venv
.venv\Scripts\activate   # Windows
source .venv/bin/activate  # Mac/Linux

3 Install dependencies

pip install -r requirements.txt

4 Add API Key

ALPHAVANTAGE_API_KEY=YOUR_KEY_HERE

Running the Pipeline

python src/pull_daily.py

This will:

Pull data for configured symbols

Incrementally load new records

Update SQLite database

Append to run log

Update CSV snapshots

Verifying Database

python src/verify_db.py

Exporting Combined Dataset

python src/export_all_symbols.py

