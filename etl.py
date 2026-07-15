#!/usr/bin/env python3
"""ETL: online_retail_II.csv → Supabase PG star schema. Idempotent, batched."""

import os
import sys
import pandas as pd
from psycopg2 import connect, extras
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()

CSV_PATH = "data/online_retail_II.csv"
BATCH_SIZE = 100000
PAGE_SIZE = 50000
DB_URL = os.environ["SUPABASE_DB_STRING"]


def load_and_clean(csv_path):
    """Read entire CSV, clean, parse. Return DataFrame."""
    t0 = datetime.now()
    df = pd.read_csv(
        csv_path,
        encoding="latin1",
        dtype={"Customer ID": "Int64"},
        keep_default_na=False,
        na_values=[""],
    )
    n_raw = len(df)
    print(f"[load] read {n_raw} rows in {(datetime.now()-t0).total_seconds():.1f}s")

    # Drop rows missing key fields
    df = df[df["Invoice"].notna() & df["StockCode"].notna()]
    df = df[df["Quantity"].notna() & df["Price"].notna()]

    # Parse dates
    t1 = datetime.now()
    df["inv_date"] = pd.to_datetime(
        df["InvoiceDate"], format="%m/%d/%y %H:%M", errors="coerce"
    )
    df = df.dropna(subset=["inv_date"])
    print(f"[parse] dates parsed in {(datetime.now()-t1).total_seconds():.1f}s")

    # Derived columns
    df["date_id"] = df["inv_date"].dt.strftime("%Y%m%d").astype(int)
    df["is_credit"] = df["Invoice"].astype(str).str.startswith("C")
    df["invoice_no"] = df["Invoice"].astype(str)
    df["stock_code"] = df["StockCode"].astype(str)
    df["country_name"] = df["Country"].astype(str)

    print(
        f"[clean] {n_raw - len(df)} rows dropped (missing/bad data), "
        f"{len(df)} remain"
    )
    return df


def upsert_dimensions(cur, df):
    """Upsert all dimension tables in one pass. Return maps: natural_key → surrogate_id."""
    t0 = datetime.now()

    # --- Dim Date ---
    date_rows = df[["date_id", "inv_date"]].drop_duplicates("date_id")
    date_vals = [
        (
            int(r.date_id),
            r.inv_date.date(),
            r.inv_date.year,
            (r.inv_date.month - 1) // 3 + 1,
            r.inv_date.month,
            r.inv_date.day,
            r.inv_date.weekday(),
            r.inv_date.weekday() >= 5,
        )
        for r in date_rows.itertuples(index=False)
    ]
    extras.execute_values(
        cur,
        "INSERT INTO dim_date "
        "(date_id, full_date, year, quarter, month, day, weekday, is_weekend) "
        "VALUES %s ON CONFLICT (date_id) DO NOTHING",
        date_vals,
        page_size=PAGE_SIZE,
    )
    print(f"  dim_date: {len(date_vals)} unique dates upserted")

    # --- Dim Invoice ---
    inv_rows = df[["invoice_no", "is_credit", "date_id"]].drop_duplicates("invoice_no")
    inv_vals = [
        (r.invoice_no, bool(r.is_credit), int(r.date_id))
        for r in inv_rows.itertuples(index=False)
    ]
    inv_results = extras.execute_values(
        cur,
        "INSERT INTO dim_invoice (invoice_no, is_credit_note, date_id) "
        "VALUES %s ON CONFLICT (invoice_no) "
        "DO UPDATE SET date_id = EXCLUDED.date_id "
        "RETURNING invoice_id, invoice_no",
        inv_vals,
        fetch=True,
    )
    inv_map = {r[1]: r[0] for r in inv_results}
    print(f"  dim_invoice: {len(inv_map)} invoices upserted")

    # --- Dim Product ---
    prod_rows = df[["stock_code", "Description"]].drop_duplicates("stock_code")
    prod_vals = [
        (r.stock_code, str(r.Description or "").strip())
        for r in prod_rows.itertuples(index=False)
    ]
    prod_results = extras.execute_values(
        cur,
        "INSERT INTO dim_product (stock_code, description) VALUES %s "
        "ON CONFLICT (stock_code) "
        "DO UPDATE SET description = EXCLUDED.description "
        "RETURNING product_id, stock_code",
        prod_vals,
        fetch=True,
    )
    prod_map = {r[1]: r[0] for r in prod_results}
    print(f"  dim_product: {len(prod_map)} products upserted")

    # --- Dim Country ---
    country_rows = df[["country_name"]].drop_duplicates("country_name")
    country_vals = [(r.country_name,) for r in country_rows.itertuples(index=False)]
    extras.execute_values(
        cur,
        "INSERT INTO dim_country (country_name) VALUES %s "
        "ON CONFLICT (country_name) DO NOTHING",
        country_vals,
        page_size=PAGE_SIZE,
    )
    cur.execute("SELECT country_id, country_name FROM dim_country")
    country_map = {r[1]: r[0] for r in cur.fetchall()}
    print(f"  dim_country: {len(country_map)} countries upserted")

    # --- Dim Customer ---
    valid_cust = df[df["Customer ID"].notna()]["Customer ID"].unique()
    cust_vals = [(int(c),) for c in valid_cust]
    if cust_vals:
        extras.execute_values(
            cur,
            "INSERT INTO dim_customer (customer_no) VALUES %s "
            "ON CONFLICT (customer_no) DO NOTHING",
            cust_vals,
            page_size=PAGE_SIZE,
        )
    cur.execute("SELECT customer_id, customer_no FROM dim_customer")
    cust_map = {r[1]: r[0] for r in cur.fetchall()}
    print(f"  dim_customer: {len(cust_map)} customers upserted")

    print(
        f"[dims] all dimensions upserted in "
        f"{(datetime.now()-t0).total_seconds():.1f}s\n"
    )
    return inv_map, prod_map, cust_map, country_map


def batch_fact_inserts(cur, df, inv_map, prod_map, cust_map, country_map):
    """Insert fact rows in batches, skipping duplicates via ON CONFLICT."""
    t0 = datetime.now()
    total_rows = len(df)
    attempted = 0

    for batch_num, start in enumerate(range(0, total_rows, BATCH_SIZE), start=1):
        end = min(start + BATCH_SIZE, total_rows)
        chunk = df.iloc[start:end]

        # Map FK values using vectorized lookups, then build rows
        chunk_inv = chunk["invoice_no"].map(inv_map)
        chunk_prod = chunk["stock_code"].map(prod_map)
        chunk_ctry = chunk["country_name"].map(country_map)
        mask = chunk_inv.notna() & chunk_prod.notna() & chunk_ctry.notna()
        chunk = chunk.loc[mask]
        chunk_inv = chunk_inv[mask].astype(int)
        chunk_prod = chunk_prod[mask].astype(int)
        chunk_ctry = chunk_ctry[mask].astype(int)

        has_cust = chunk["Customer ID"].notna()
        chunk_cust = chunk["Customer ID"].map(cust_map)

        # Rows with customer
        with_cust = chunk.loc[has_cust & chunk_cust.notna()]
        fact_rows_with_cust = list(zip(
            chunk_inv.loc[with_cust.index],
            chunk_prod.loc[with_cust.index],
            with_cust["Quantity"].astype(int),
            with_cust["Price"].astype(float),
            chunk_ctry.loc[with_cust.index],
            chunk_cust.loc[with_cust.index].astype(int),
        ))

        # Rows without customer
        no_cust = chunk.loc[~has_cust]
        fact_rows_no_cust = list(zip(
            chunk_inv.loc[no_cust.index],
            chunk_prod.loc[no_cust.index],
            no_cust["Quantity"].astype(int),
            no_cust["Price"].astype(float),
            chunk_ctry.loc[no_cust.index],
        ))

        if fact_rows_with_cust:
            extras.execute_values(
                cur,
                "INSERT INTO fact_sales "
                "(invoice_id, product_id, quantity, unit_price, country_id, customer_id) "
                "VALUES %s ON CONFLICT "
                "(invoice_id, product_id, customer_id, quantity, unit_price) "
                "WHERE customer_id IS NOT NULL DO NOTHING",
                fact_rows_with_cust,
                page_size=PAGE_SIZE,
            )

        if fact_rows_no_cust:
            extras.execute_values(
                cur,
                "INSERT INTO fact_sales "
                "(invoice_id, product_id, quantity, unit_price, country_id) "
                "VALUES %s ON CONFLICT "
                "(invoice_id, product_id, quantity, unit_price) "
                "WHERE customer_id IS NULL DO NOTHING",
                fact_rows_no_cust,
                page_size=PAGE_SIZE,
            )

        batch_attempt = len(fact_rows_with_cust) + len(fact_rows_no_cust)
        attempted += batch_attempt
        pct = (end / total_rows) * 100
        elapsed = (datetime.now() - t0).total_seconds()
        rate = attempted / elapsed if elapsed > 0 else 0
        print(
            f"  [{pct:5.1f}%] batch {batch_num}: "
            f"{batch_attempt} rows → fact_sales "
            f"({attempted} total attempted, {rate:.0f} rows/s)"
        )

    return attempted


def run_etl():
    conn = connect(DB_URL)
    cur = conn.cursor()

    # --- Step 1: Load & clean all data ---
    df = load_and_clean(CSV_PATH)

    # --- Step 2: Upsert all dimensions (one round trip each) ---
    inv_map, prod_map, cust_map, country_map = upsert_dimensions(cur, df)
    conn.commit()

    # --- Step 3: Batch insert facts ---
    print("--- Fact inserts ---")
    attempted = batch_fact_inserts(cur, df, inv_map, prod_map, cust_map, country_map)
    conn.commit()

    # --- Final counts ---
    cur.execute("SELECT COUNT(*) FROM fact_sales")
    fact_count = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM dim_invoice")
    inv_count = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM dim_product")
    prod_count = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM dim_customer")
    cust_count = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM dim_country")
    ctry_count = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM dim_date")
    date_count = cur.fetchone()[0]

    cur.close()
    conn.close()

    print(f"\n{'='*50}")
    print(f"ETL complete!")
    print(f"  fact_sales:   {fact_count} rows (attempted {attempted})")
    print(f"  dim_invoice:  {inv_count}")
    print(f"  dim_product:  {prod_count}")
    print(f"  dim_customer: {cust_count}")
    print(f"  dim_country:  {ctry_count}")
    print(f"  dim_date:     {date_count}")


if __name__ == "__main__":
    try:
        run_etl()
    except Exception as e:
        import traceback
        traceback.print_exc()
        print(f"\nETL failed: {e}", file=sys.stderr)
        sys.exit(1)
