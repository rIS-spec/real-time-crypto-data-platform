"""One transaction per bounded micro-batch in the single-broker local stack."""
import os
from contextlib import closing
from itertools import chain

import psycopg2
from psycopg2.extras import execute_values

COLUMNS = (
    "event_id", "coin_id", "coin_name", "symbol", "price_usd", "price_change_24h",
    "price_change_pct_24h", "market_cap", "volume_24h", "high_24h", "low_24h",
    "fetched_at", "source", "processed_at",
)
INSERT = (
    "INSERT INTO crypto_events (" + ", ".join(COLUMNS) + ") VALUES %s "
    "ON CONFLICT (event_id) DO NOTHING"
)


def connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "data_platform"),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        sslmode=os.getenv("POSTGRES_SSLMODE", "disable"),
        connect_timeout=10, options="-c timezone=UTC",
    )


def validated(rows):
    for row in rows:
        if not row[0] or not row[0].strip():
            raise ValueError("Missing event_id. Refusing to checkpoint an unsafe batch.")
        yield tuple(row)


def insert_rows(cursor, rows):
    execute_values(cursor, INSERT, validated(rows), page_size=500)


def write_to_postgres(batch_df, batch_id):
    rows = iter(batch_df.select(*COLUMNS).toLocalIterator())
    first = next(rows, None)
    if first is None:
        return
    with closing(connect()) as db, db, db.cursor() as cursor:
        insert_rows(cursor, chain([first], rows))
    print(f"Committed Spark batch {batch_id}", flush=True)


def check_replay():
    """Verify the real table contract and replay two writes in a private temp table."""
    with closing(connect()) as db, db.cursor() as cursor:
        cursor.execute("EXPLAIN " + INSERT.replace("VALUES %s", "SELECT "
                       + ", ".join(COLUMNS) + " FROM crypto_events WHERE false"))
        cursor.execute("CREATE TEMP TABLE crypto_events "
                       "(LIKE public.crypto_events INCLUDING INDEXES)")
        # LIKE copies NOT NULL but omits serial defaults. Give this test its own IDs.
        cursor.execute("ALTER TABLE pg_temp.crypto_events ALTER COLUMN id "
                       "ADD GENERATED ALWAYS AS IDENTITY")
        cursor.execute("SET LOCAL search_path = pg_temp")
        values = dict(event_id="replay-test", coin_id="bitcoin", coin_name="Bitcoin",
                      symbol="BTC", price_usd=1, source="test",
                      fetched_at="2026-01-01T00:00:00Z", processed_at="2026-01-01T00:00:01Z")
        row = tuple(values.get(name) for name in COLUMNS)
        for _ in range(2):
            insert_rows(cursor, [row])
        cursor.execute("SELECT count(*) FROM pg_temp.crypto_events")
        if cursor.fetchone()[0] != 1:
            raise RuntimeError("Replay inserted a duplicate")
        db.rollback()
    print("PASS: two writes, one temporary row. No live rows changed.")


if __name__ == "__main__":
    check_replay()
