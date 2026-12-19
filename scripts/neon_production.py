"""Production importer for the December 2026 snapshot.

From the project root run python -m scripts.neon_production --preview.
Only --apply plus explicit confirmation can commit. Uses the original local
settings and CSV. The production host fingerprint is specific to this project.
"""
import hashlib
import argparse
import csv
import getpass
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import psycopg2 as pg
from psycopg2.extras import execute_values

CSV = Path('demo_data/ml_predictions.csv')
COINS = {'bitcoin', 'ethereum', 'dogecoin', 'solana', 'ripple'}
VERSION = 'iforest_hourly_walk_v1'
COMMON = ('price_usd price_change_24h price_change_pct_24h market_cap '
          'volume_24h high_24h low_24h fetched_at source')
OHLC = 'open_price high_price low_price close_price avg_price volatility_std '
# All SQL identifiers are fixed here, never supplied by the CSV or command line.
SPEC = {
    'crypto_events': ('event_id', 'event_id coin_id coin_name symbol processed_at ' + COMMON),
    'fact_crypto_prices': ('event_id', 'event_id coin_id date_key ' + COMMON),
    'fact_hourly_market': ('coin_id hour_bucket', 'coin_id hour_bucket ' + OHLC + 'avg_volume_24h sample_count'),
    'fact_daily_market': ('coin_id date_key', 'coin_id date_key ' + OHLC + 'daily_return_pct max_drawdown_pct sample_count'),
    'ml_predictions': ('source_event_id', 'source_event_id coin_id price_usd prediction anomaly_score is_anomaly model_version predicted_at'),
    'fact_anomalies': ('source_event_id model_name', 'source_event_id coin_id model_name anomaly_score is_anomaly price_usd predicted_at'),
}


def check(ok, msg):
    if not ok:
        raise ValueError(msg)


def hour(ts):
    return ts.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)


def predictions(events, path):
    latest = {}
    for event in events:
        eid, coin, _, _, _, price = event[:6]
        ts = event[-2]
        key = coin, hour(ts)
        latest[key] = max(latest.get(key, (ts, eid, price)), (ts, eid, price))
    expected = {}
    for coin in COINS:
        times = sorted(h for c, h in latest if c == coin)
        check(len(times) == 720 and (times[-1]-times[0]).total_seconds() == 719*3600,
              f'Expected 720 consecutive hours for {coin}')
        for i in range(168, 720):
            ts, eid, price = latest[coin, times[i]]
            cutoff = latest[coin, times[(i // 24)*24 - 1]][0]
            expected[eid] = (coin, ts, price, cutoff)
    scores, flags = [], []
    with path.open(encoding='utf-8-sig', newline='') as fh:
        for n, row in enumerate(csv.DictReader(fh), 2):
            eid = row['source_event_id']
            check(eid in expected, f'Unexpected or duplicate CSV event on line {n}')
            coin, ts, price, cutoff = expected.pop(eid)
            check(coin == row['coin_id'] and ts == datetime.fromisoformat(row['fetched_at'])
                  and cutoff == datetime.fromisoformat(row['trained_through'])
                  and abs(price - Decimal(row['price_usd'])) < Decimal('0.000000005'),
                  f'CSV and local event disagree on line {n}')
            score = Decimal(row['anomaly_score'])
            flag = score < 0
            check(score.is_finite() and str(flag) == row['is_anomaly']
                  and row['model_version'] == VERSION
                  and row['prediction'] == ('anomaly' if flag else 'normal'),
                  f'Invalid score metadata on line {n}')
            # Demo timeline uses observed event time; these are retrospective scores.
            scores.append((eid, coin, price, row['prediction'], score, flag, VERSION, ts))
            if flag:
                flags.append((eid, coin, VERSION, score, True, price, ts))
    check(not expected and len(scores) == 2760 and len(flags) == 178,
          'Expected December snapshot with 2760 predictions and 178 flags')
    return scores, flags


def snapshot(conn, path=CSV):
    conn.set_session(readonly=True, isolation_level='REPEATABLE READ')
    data = {}
    with conn.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        for table in list(SPEC)[:4]:
            cols = ','.join(SPEC[table][1].split())
            where = " WHERE source IN ('coingecko','coingecko_backfill')" if table == 'crypto_events' else ''
            cur.execute(f'SELECT {cols} FROM public.{table}{where}')
            data[table] = cur.fetchall()
    events = data['crypto_events']
    facts = data['fact_crypto_prices']
    check(len(events) == len(facts) == 3620, 'Expected 3620 local events and price facts')
    check(Counter(e[1] for e in events) == Counter({c: 724 for c in COINS}), 'Unexpected coin counts')
    check({e[:2]+e[5:] for e in events} == {f[:2]+f[3:] for f in facts}
          and all(e[0] and e[5] > 0 and e[-2] for e in events), 'Refresh local price facts first')
    for table, size, key in [('fact_hourly_market', 3600, hour),
                             ('fact_daily_market', 155, lambda t: int(t.strftime('%Y%m%d')))]:
        counts = Counter((e[1], key(e[-2])) for e in events)
        rows = data[table]
        check(len(rows) == size and dict(counts) == {(r[0], r[1]): r[-1] for r in rows},
              f'Stale or missing {table} aggregates')
    data['ml_predictions'], data['fact_anomalies'] = predictions(events, path)
    return data



HOST_SHA256 = "d0addda1b2df61677977e5243485d0a94faebe7fc7325d93d8ee9a4ae283a77a"
BASE = (110, 110, 0, 0, 90, 0)
FINAL = (3730, 3730, 3600, 155, 2850, 178)


def inspect_target(cur):
    cur.execute("SELECT " + ','.join(f'(SELECT count(*) FROM public.{t})' for t in SPEC))
    totals = cur.fetchone()
    print('Production counts:', dict(zip(SPEC, totals)))
    check(totals in (BASE, FINAL), 'Unexpected counts. Review the branch and legacy records first.')
    cur.execute("""
        SELECT count(DISTINCT e.event_id), count(DISTINCT e.coin_id),
               count(f.event_id) FILTER (WHERE f.coin_id=e.coin_id AND f.price_usd=e.price_usd),
               (SELECT count(*) FROM information_schema.tables
                WHERE table_schema='public' AND table_type='BASE TABLE'),
               (SELECT count(*) FROM information_schema.views WHERE table_schema='public'
                AND table_name IN ('vw_coin_analytics','vw_market_summary')),
               (SELECT count(*) FROM public.ml_predictions WHERE model_version=%s),
               (SELECT count(*) FROM public.fact_anomalies WHERE model_name=%s AND is_anomaly)
        FROM public.crypto_events e LEFT JOIN public.fact_crypto_prices f USING(event_id)
    """, (VERSION, VERSION))
    expected = (totals[0], 5, totals[0], 13, 2, * ((2760, 178) if totals == FINAL else (0, 0)))
    actual = cur.fetchone()
    check(actual == expected, f'Schema or linkage mismatch: {actual}, expected {expected}')
    print('Schema, event IDs and price links passed.')
    return totals


def transfer(conn, data, apply):
    # Caller closes the connection on any error, rolling back incomplete work.
    with conn.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'; SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='60s'")
        if apply:
            cur.execute('LOCK TABLE ' + ','.join('public.'+t for t in SPEC) + ' IN SHARE ROW EXCLUSIVE MODE')
        before = inspect_target(cur)
        for table, (keys, columns) in SPEC.items():
            cols = ','.join(columns.split())
            join = ','.join(keys.split())
            stage = 'incoming_' + table
            cur.execute(f'CREATE TEMP TABLE {stage} ON COMMIT DROP AS SELECT {cols} FROM public.{table} WITH NO DATA')
            execute_values(cur, f'INSERT INTO {stage} ({cols}) VALUES %s', data[table], page_size=1000)
            if table == 'crypto_events':
                cur.execute(f"""SELECT count(*) FROM {stage} s JOIN public.crypto_events t
                    USING (coin_id,fetched_at) WHERE t.event_id IS DISTINCT FROM s.event_id""")
                check(cur.fetchone()[0] == 0, 'Conflicting event IDs at the same coin and timestamp')
            cur.execute(f"""SELECT count(*) FROM {stage} s JOIN public.{table} t USING ({join})
                        WHERE ROW({','.join('s.'+c for c in columns.split())})
                        IS DISTINCT FROM ROW({','.join('t.'+c for c in columns.split())})""")
            check(cur.fetchone()[0] == 0, f'Existing {table} values differ. Stopped without overwriting.')
            missing = f'SELECT {cols} FROM {stage} EXCEPT SELECT {cols} FROM public.{table}'
            cur.execute(f'SELECT count(*) FROM ({missing}) delta')
            count = cur.fetchone()[0]
            print(f'{table}: {count} new, {len(data[table])-count} matching')
            check(count == (len(data[table]) if before == BASE else 0),
                  f'Unexpected overlap in {table}')
            if apply and count:
                cur.execute(f'INSERT INTO public.{table} ({cols}) ' + missing)
                cur.execute(f'SELECT count(*) FROM ({missing}) delta')
                check(cur.fetchone()[0] == 0, f'Verification failed for {table}')
        if apply:
            check(inspect_target(cur) == FINAL, 'Post-load count mismatch')
    if apply:
        conn.commit()
    else:
        conn.rollback()


def main():
    from api_service.config import get_settings
    import certifi

    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--preview', action='store_true')
    mode.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    with closing(pg.connect(get_settings().POSTGRES_URL, connect_timeout=8)) as local:
        check(local.info.host in ('localhost','127.0.0.1','::1') and local.info.dbname == 'data_platform',
              'Expected local data_platform')
        data = snapshot(local)
    for name, rows in data.items():
        print(name, len(rows))
    print('Local checks passed.')
    host = input('Direct production hostname only: ').strip().lower()
    check(hashlib.sha256(host.encode()).hexdigest() == HOST_SHA256,
          'Endpoint differs from the production screenshot. No remote connection attempted.')
    role = input('Production role: ').strip()
    check(bool(role), 'Missing role')
    if args.apply:
        check(input('Type IMPORT production to commit this snapshot: ') == 'IMPORT production', 'Cancelled')
    password = getpass.getpass('Neon password (hidden): ')
    check(password, 'Missing password')
    with closing(pg.connect(host=host, dbname='neondb', user=role, password=password,
                            port=5432, sslmode='verify-full', sslrootcert=certifi.where(),
                            connect_timeout=20)) as target:
        transfer(target, data, args.apply)
    print('Committed and verified.' if args.apply else 'Preview rolled back. No permanent changes.')


if __name__ == '__main__':
    try:
        main()
    except pg.Error as exc:
        raise SystemExit(f'Database error {exc.pgcode or "connection"}: '
                         + (exc.diag.message_primary or 'Check host, role, password and TLS.')) from None
    except (ValueError, FileNotFoundError, KeyError) as exc:
        raise SystemExit(str(exc)) from None
