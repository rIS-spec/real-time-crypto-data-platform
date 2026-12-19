"""Build local demo facts from CoinGecko observations. Run from the project root.

python warehouse/load_data.py              # preview (temporary tables only)
python warehouse/load_data.py --apply      # commit to Docker data_platform
Use --container NAME if the PostgreSQL container has a different name.
Requires Docker CLI and the v3 schema. No Python packages or .env needed.
"""
import argparse
import subprocess

PREVIEW = """
BEGIN ISOLATION LEVEL REPEATABLE READ;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL search_path = pg_catalog, public;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
DO $$
BEGIN
  IF current_database() <> 'data_platform' THEN
    RAISE EXCEPTION 'Expected local data_platform database';
  END IF;
END $$;

CREATE TEMP TABLE observations ON COMMIT DROP AS
SELECT event_id, coin_id, to_char(fetched_at,'YYYYMMDD')::int AS date_key,
       price_usd, price_change_24h, price_change_pct_24h, market_cap,
       volume_24h, high_24h, low_24h, fetched_at, source
FROM public.crypto_events
WHERE source IN ('coingecko','coingecko_backfill');

DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM observations) THEN
    RAISE EXCEPTION 'No eligible observations';
  END IF;
  IF EXISTS (SELECT FROM observations o
             LEFT JOIN public.dim_coin c USING (coin_id)
             LEFT JOIN public.dim_date d USING (date_key)
             WHERE c.coin_id IS NULL OR d.date_key IS NULL
                OR nullif(trim(o.event_id),'') IS NULL OR o.price_usd IS NULL
                OR o.price_usd <= 0 OR o.price_usd = 'NaN'::numeric) THEN
    RAISE EXCEPTION 'Invalid event, unknown coin or missing calendar date';
  END IF;
END $$;
ALTER TABLE observations ADD PRIMARY KEY (event_id);

-- OHLC uses observed samples. Hourly volume is the mean of rolling 24h values.
-- Sample standard deviation remains NULL for single-observation buckets.
CREATE TEMP TABLE hourly ON COMMIT DROP AS
SELECT coin_id, date_trunc('hour', fetched_at) AS hour_bucket,
       (array_agg(price_usd ORDER BY fetched_at,event_id))[1] AS open_price,
       max(price_usd) AS high_price, min(price_usd) AS low_price,
       (array_agg(price_usd ORDER BY fetched_at DESC,event_id DESC))[1] AS close_price,
       avg(price_usd) AS avg_price, stddev_samp(price_usd) AS volatility_std,
       avg(volume_24h) AS avg_volume_24h, count(*)::int AS sample_count
FROM observations GROUP BY 1,2;

-- Daily return is first-to-last within each observed UTC day.
-- Drawdown is a nonnegative percentage from the highest price so far that day.
CREATE TEMP TABLE daily ON COMMIT DROP AS
WITH peaks AS (
  SELECT *, max(price_usd) OVER (PARTITION BY coin_id,date_key
    ORDER BY fetched_at,event_id ROWS UNBOUNDED PRECEDING) AS peak
  FROM observations
), stats AS (
  SELECT coin_id,date_key,
         (array_agg(price_usd ORDER BY fetched_at,event_id))[1] AS open_price,
         max(price_usd) AS high_price, min(price_usd) AS low_price,
         (array_agg(price_usd ORDER BY fetched_at DESC,event_id DESC))[1] AS close_price,
         avg(price_usd) AS avg_price, stddev_samp(price_usd) AS volatility_std,
         max(100*(peak-price_usd)/peak) AS max_drawdown_pct, count(*)::int AS sample_count
  FROM peaks GROUP BY 1,2
)
SELECT *, CASE WHEN sample_count > 1 THEN 100*(close_price-open_price)/open_price END
          AS daily_return_pct FROM stats;

SELECT current_database() AS db, (SELECT count(*) FROM observations) AS prices,
       (SELECT count(*) FROM hourly) AS hourly_rows, (SELECT count(*) FROM daily) AS daily_rows,
       (SELECT count(*) FROM public.crypto_events)-(SELECT count(*) FROM observations) AS excluded;
SELECT coin_id,count(*) AS samples,min(fetched_at) AS first_utc,max(fetched_at) AS last_utc
FROM observations GROUP BY coin_id ORDER BY coin_id;
"""

# All identifiers are fixed here. Never interpolate user input into SQL.
TABLES = [
    ("fact_crypto_prices", "observations", "event_id",
     "coin_id date_key price_usd price_change_24h price_change_pct_24h market_cap "
     "volume_24h high_24h low_24h fetched_at source"),
    ("fact_hourly_market", "hourly", "coin_id hour_bucket",
     "open_price high_price low_price close_price avg_price volatility_std avg_volume_24h sample_count"),
    ("fact_daily_market", "daily", "coin_id date_key",
     "open_price high_price low_price close_price avg_price daily_return_pct volatility_std "
     "max_drawdown_pct sample_count"),
]


def upsert(target, stage, keys, fields):
    key = ", ".join(keys.split())
    cols = key + ", " + ", ".join(fields.split())
    assignments = ", ".join(f"{f}=excluded.{f}" for f in fields.split())
    if stage != "observations":
        assignments += ", updated_at=CURRENT_TIMESTAMP"
    # Never delete other facts or silently mix them with the demo snapshot.
    return f"""
    DO $$
    BEGIN
      IF EXISTS (SELECT {key} FROM public.{target} EXCEPT SELECT {key} FROM {stage}) THEN
        RAISE EXCEPTION 'Unrelated rows in {target}. Use an isolated demo database.';
      END IF;
    END $$;
    INSERT INTO public.{target} ({cols})
    SELECT {cols} FROM {stage}
    ON CONFLICT ({key}) DO UPDATE SET {assignments};
    """


def build_sql(apply=False):
    if not apply:
        return PREVIEW + "\nROLLBACK;\n"
    writes = "".join(upsert(*table) for table in TABLES)
    return PREVIEW + writes + """
    SELECT (SELECT count(*) FROM public.fact_crypto_prices) AS prices,
           (SELECT sum(sample_count) FROM public.fact_hourly_market) AS hourly_samples,
           (SELECT sum(sample_count) FROM public.fact_daily_market) AS daily_samples;
    COMMIT;
    """


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--container", default="postgres_db")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    command = [
        "docker", "exec", "-i", args.container, "sh", "-c",
        'exec psql -X -v ON_ERROR_STOP=1 -P pager=off -U "$POSTGRES_USER" -d data_platform',
    ]
    try:
        subprocess.run(command, input=build_sql(args.apply), text=True, check=True)
    except FileNotFoundError:
        parser.error("Docker CLI missing. Run from your computer with Docker Desktop running.")
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode) from None
    print("Committed local facts." if args.apply else "Preview only. No permanent changes.")


if __name__ == "__main__":
    main()
