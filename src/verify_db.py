import sqlite3
from pathlib import Path

def main():
    db_path = Path(__file__).resolve().parents[1] / "data" / "prices.db"
    conn = sqlite3.connect(db_path)

    try:
        total = conn.execute("SELECT COUNT(*) FROM prices;").fetchone()[0]
        symbols = conn.execute("SELECT symbol, COUNT(*) FROM prices GROUP BY symbol ORDER BY symbol;").fetchall()
        date_min, date_max = conn.execute("SELECT MIN(date), MAX(date) FROM prices;").fetchone()

        print(f"DB: {db_path}")
        print(f"Total rows: {total}")
        print(f"Date range: {date_min} → {date_max}")
        print("\nRows per symbol:")
        for sym, cnt in symbols:
            print(f"  {sym}: {cnt}")

    finally:
        conn.close()

if __name__ == "__main__":
    main()