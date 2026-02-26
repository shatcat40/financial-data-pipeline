"""
pull_daily.py
Artifact 1: Daily Stock Data Pipeline (Alpha Vantage) + SQLite

- Loads ALPHAVANTAGE_API_KEY from PROJECT_ROOT/.env
- Pulls TIME_SERIES_DAILY for a list of symbols
- Transforms to clean DataFrame (typed columns)
- Saves CSVs to PROJECT_ROOT/data/<SYMBOL>_daily.csv
- Loads/upserts into SQLite: PROJECT_ROOT/data/prices.db
"""

from __future__ import annotations

import os
import time
import sqlite3
from pathlib import Path

import requests
import pandas as pd
from dotenv import load_dotenv

from datetime import datetime, timezone
import csv

BASE_URL = "https://www.alphavantage.co/query"


def project_root() -> Path:
    return Path(__file__).resolve().parents[1]  # src/ -> project root


def load_api_key() -> str:
    root = project_root()
    env_path = root / ".env"
    load_dotenv(env_path)

    api_key = os.getenv("ALPHAVANTAGE_API_KEY")
    if not api_key:
        raise RuntimeError(
            f"Missing ALPHAVANTAGE_API_KEY in {env_path}. "
            "Create .env in the project root and add: ALPHAVANTAGE_API_KEY=YOUR_KEY"
        )
    return api_key


def fetch_daily(symbol: str, api_key: str) -> dict:
    params = {"function": "TIME_SERIES_DAILY", "symbol": symbol, "apikey": api_key}
    r = requests.get(BASE_URL, params=params, timeout=30)
    r.raise_for_status()
    payload = r.json()

    if "Note" in payload:
        raise RuntimeError(f"Rate limit hit / notice from API: {payload['Note']}")
    if "Error Message" in payload:
        raise RuntimeError(f"API error: {payload['Error Message']}")

    return payload


def to_dataframe(payload: dict) -> pd.DataFrame:
    ts = payload.get("Time Series (Daily)")
    if not ts:
        raise ValueError(f"Missing 'Time Series (Daily)' in response. Full response: {payload}")

    df = pd.DataFrame.from_dict(ts, orient="index")
    df.index.name = "date"
    df.reset_index(inplace=True)

    # Alpha Vantage keys: 1. open, 2. high, 3. low, 4. close, 5. volume
    df.columns = ["date", "open", "high", "low", "close", "volume"]

    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    for c in ["open", "high", "low", "close"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce")

    df = df.dropna(subset=["date", "open", "high", "low", "close"]).reset_index(drop=True)
    df = df.sort_values("date").reset_index(drop=True)
    return df


def save_csv(df: pd.DataFrame, symbol: str) -> Path:
    root = project_root()
    data_dir = root / "data"
    data_dir.mkdir(exist_ok=True)

    out_path = data_dir / f"{symbol}_daily.csv"
    df.to_csv(out_path, index=False)
    return out_path


def get_db_path() -> Path:
    root = project_root()
    data_dir = root / "data"
    data_dir.mkdir(exist_ok=True)
    return data_dir / "prices.db"


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS prices (
            symbol TEXT NOT NULL,
            date   TEXT NOT NULL,   -- stored as ISO string YYYY-MM-DD
            open   REAL,
            high   REAL,
            low    REAL,
            close  REAL,
            volume INTEGER,
            PRIMARY KEY (symbol, date)
        );
        """
    )
    conn.commit()

def get_max_date(conn: sqlite3.Connection, symbol: str) -> str | None:
    """
    Returns the latest date (YYYY-MM-DD) we have for a symbol, or None if symbol not present.
    """
    row = conn.execute(
        "SELECT MAX(date) FROM prices WHERE symbol = ?;",
        (symbol,),
    ).fetchone()
    return row[0] if row and row[0] else None

def filter_new_rows(df: pd.DataFrame, max_date: str | None) -> pd.DataFrame:
    """
    Given a df with a 'date' column (python date objects), return only rows newer than max_date.
    max_date is a string YYYY-MM-DD from SQLite.
    """
    if not max_date:
        return df  # first run for this symbol

    max_dt = pd.to_datetime(max_date).date()
    return df[df["date"] > max_dt].copy()

def upsert_prices(conn: sqlite3.Connection, symbol: str, df: pd.DataFrame) -> int:
    """
    Upsert rows for a symbol. Returns number of rows attempted.
    Using PRIMARY KEY(symbol,date) + ON CONFLICT to prevent duplicates.
    """
    # ensure we have the expected columns
    needed = ["date", "open", "high", "low", "close", "volume"]
    missing = [c for c in needed if c not in df.columns]
    if missing:
        raise ValueError(f"DataFrame missing columns: {missing}")

    # Convert date to ISO string for SQLite storage
    rows = []
    for _, r in df.iterrows():
        rows.append(
            (
                symbol,
                str(r["date"]),  # YYYY-MM-DD
                float(r["open"]) if pd.notna(r["open"]) else None,
                float(r["high"]) if pd.notna(r["high"]) else None,
                float(r["low"]) if pd.notna(r["low"]) else None,
                float(r["close"]) if pd.notna(r["close"]) else None,
                int(r["volume"]) if pd.notna(r["volume"]) else None,
            )
        )

    conn.executemany(
        """
        INSERT INTO prices (symbol, date, open, high, low, close, volume)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(symbol, date) DO UPDATE SET
            open=excluded.open,
            high=excluded.high,
            low=excluded.low,
            close=excluded.close,
            volume=excluded.volume;
        """,
        rows,
    )
    conn.commit()
    return len(rows)

def get_run_log_path() -> Path:
    root = project_root()
    data_dir = root / "data"
    data_dir.mkdir(exist_ok=True)
    return data_dir / "run_log.csv"


def append_run_log(
    *,
    run_ts_utc: str,
    symbol: str,
    status: str,
    rows_upserted: int | None,
    csv_path: str | None,
    db_path: str,
    error: str | None
) -> None:
    """
    Append one row per symbol per run.
    Creates the CSV with headers if it doesn't exist yet.
    """
    log_path = get_run_log_path()
    is_new = not log_path.exists()

    fieldnames = [
        "run_ts_utc",
        "symbol",
        "status",           # SUCCESS / FAIL
        "rows_upserted",
        "csv_path",
        "db_path",
        "error",
    ]

    with log_path.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if is_new:
            writer.writeheader()

        writer.writerow(
            {
                "run_ts_utc": run_ts_utc,
                "symbol": symbol,
                "status": status,
                "rows_upserted": rows_upserted if rows_upserted is not None else "",
                "csv_path": csv_path if csv_path is not None else "",
                "db_path": db_path,
                "error": error if error is not None else "",
            }
        )

def main() -> None:

    api_key = load_api_key()

    symbols = ["AAPL", "MSFT", "GOOGL", "AMZN", "NVDA"]
    run_ts_utc = datetime.now(timezone.utc).isoformat(timespec="seconds")
    db_path = get_db_path()
    conn = sqlite3.connect(db_path)
    try:
        init_db(conn)

        successes = 0
        failures = 0

        for i, symbol in enumerate(symbols, start=1):
            try:
                print(f"[{i}/{len(symbols)}] Fetching {symbol}...")
                max_date = get_max_date(conn, symbol)

                payload = fetch_daily(symbol, api_key)
                df = to_dataframe(payload)

                new_df = filter_new_rows(df, max_date)

                if new_df.empty:
                    append_run_log(
                        run_ts_utc=run_ts_utc,
                        symbol=symbol,
                        status="NOOP",
                        rows_upserted=0,
                        csv_path="",
                        db_path=str(db_path),
                        error=f"No new rows (max_date={max_date})" if max_date else "No new rows",
                    )
                    print(f"ℹ️ {symbol}: no new rows to load (max_date={max_date})")
                    successes += 1
                else:
                    # Choose what you want to save:
                    # - save_csv(new_df, symbol) saves ONLY new rows each run
                    # - save_csv(df, symbol) saves full snapshot each run
                    csv_path = save_csv(df, symbol)  # full snapshot (recommended for now)

                    inserted = upsert_prices(conn, symbol, new_df)

                    append_run_log(
                        run_ts_utc=run_ts_utc,
                        symbol=symbol,
                        status="SUCCESS",
                        rows_upserted=inserted,
                        csv_path=str(csv_path),
                        db_path=str(db_path),
                        error=None,
                    )

                    print(f"✅ CSV: {csv_path}")
                    print(f"✅ SQLite: upserted {inserted} NEW rows into {db_path} (max_date was {max_date})")
                    successes += 1

            except Exception as e:
                err = str(e)

                append_run_log(
                    run_ts_utc=run_ts_utc,
                    symbol=symbol,
                    status="FAIL",
                    rows_upserted=None,
                    csv_path=None,
                    db_path=str(db_path),
                    error=err,
                )

                print(f"❌ Failed for {symbol}: {e}")
                failures += 1

            # Free-tier rate limit safety (~5 calls/min). 15s spacing is usually safe.
            if i < len(symbols):
                time.sleep(15)

        print("\nBatch complete.")
        print(f"Successes: {successes}")
        print(f"Failures:  {failures}")
        print(f"Database:  {db_path}")

    finally:
        conn.close()


if __name__ == "__main__":
    main()