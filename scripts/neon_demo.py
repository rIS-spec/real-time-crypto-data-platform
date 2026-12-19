"""December 2026 snapshot importer. Run python -m scripts.neon_demo from repo root.

Default: validate locally. --preview: compare with Neon using temporary tables.
--apply: insert missing rows in a single transaction, refusing conflicting values.
Use only the test branch for the first run. Never pass secrets as CLI arguments.
"""
import argparse
import csv
import getpass
import re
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


def transfer(conn, data, apply):
    # Caller closes the connection on any error, rolling back incomplete work.
    with conn.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'; SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='60s'")
        if apply:
            cur.execute('LOCK TABLE ' + ','.join('public.'+t for t in SPEC) + ' IN SHARE ROW EXCLUSIVE MODE')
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
            if apply and count:
                cur.execute(f'INSERT INTO public.{table} ({cols}) ' + missing)
                cur.execute(f'SELECT count(*) FROM ({missing}) delta')
                check(cur.fetchone()[0] == 0, f'Verification failed for {table}')
    if apply:
        conn.commit()
    else:
        conn.rollback()


def main():
    from api_service.config import get_settings
    import certifi

    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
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
    if not (args.preview or args.apply):
        print('No Neon connection or writes.')
        return
    host = input('Direct test branch hostname only (ep-...neon.tech): ').strip().lower()
    check(re.fullmatch(r'ep-[a-z0-9-]+(?:\.[a-z0-9-]+)+\.neon\.tech', host)
          and '-pooler.' not in host, 'Expected direct Neon hostname only')
    role = input('Neon role: ').strip()
    check(role and len(role) < 128, 'Missing role')
    if args.apply:
        print('Verify this endpoint belongs to v3-testing in Neon. The hostname alone cannot prove branch identity.')
        check(input('Retype the test hostname to confirm inserts: ').strip() == host, 'Cancelled')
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
