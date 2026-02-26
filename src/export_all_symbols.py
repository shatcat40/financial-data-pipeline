import sqlite3
import pandas as pd
from pathlib import Path

def main():
    root = Path(__file__).resolve().parents[1]
    db_path = root / "data" / "prices.db"
    out_path = root / "data" / "all_symbols_daily.csv"

    conn = sqlite3.connect(db_path)
    try:
        df = pd.read_sql_query(
            """
            SELECT symbol, date, open, high, low, close, volume
            FROM prices
            ORDER BY symbol, date;
            """,
            conn
        )
    finally:
        conn.close()

    df.to_csv(out_path, index=False)
    print(f"Exported {len(df)} rows to {out_path}")

if __name__ == "__main__":
    main()