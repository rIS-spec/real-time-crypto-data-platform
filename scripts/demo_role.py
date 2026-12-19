"""Local operator tool. Run from repo root with python -m scripts.demo_role.
Default is inspection. --create sets up a disabled role. Reset ONLY its
password in Neon before --enable. --test checks a fresh reader connection.
"""
import argparse
import hashlib
import secrets
from contextlib import closing
from getpass import getpass

import certifi
import psycopg2 as pg
from scripts.neon_production import HOST_SHA256

ROLE = "crypto_demo_reader"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def audit(cur):
    cur.execute("""SELECT rolcanlogin, rolsuper OR rolcreaterole OR rolcreatedb OR
        rolreplication OR rolbypassrls OR EXISTS
        (SELECT FROM pg_auth_members WHERE member=r.oid)
        FROM pg_roles r WHERE rolname=%s""", (ROLE,))
    row = cur.fetchone()
    require(row and not row[1], 'Missing or privileged role. Stop and review.')
    cur.execute("""SELECT relname,
      has_any_column_privilege(%s,c.oid,'SELECT'),
      has_table_privilege(%s,c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
      OR has_any_column_privilege(%s,c.oid,'INSERT,UPDATE,REFERENCES')
      FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
      WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f')""", (ROLE,)*3)
    tables = cur.fetchall()
    require({name for name,read,_ in tables if read} == {'crypto_events','ml_predictions'}
            and not any(write for _,_,write in tables), 'Unexpected public table access.')
    cur.execute("SELECT has_schema_privilege(%s,'public','CREATE')", (ROLE,))
    require(not cur.fetchone()[0], 'Unexpected public schema CREATE privilege.')
    return row[0]


def run(conn, mode):
    with conn.cursor() as cur:
        cur.execute("SELECT current_database(),current_user")
        require(cur.fetchone() == ('neondb', ROLE if mode == 'test' else 'neondb_owner'),
                'Unexpected database or role.')
        if mode != 'test':
            cur.execute("""SELECT (SELECT count(*) FROM public.crypto_events),
                (SELECT count(*) FROM public.ml_predictions
                 WHERE model_version='iforest_hourly_walk_v1' AND is_anomaly)""")
            require(cur.fetchone() == (3730,178), 'Unexpected production snapshot.')
        cur.execute('SELECT 1 FROM pg_roles WHERE rolname=%s', (ROLE,))
        exists = cur.fetchone() is not None
        if mode == 'create':
            require(not exists, 'Role already exists. Run inspection without flags.')
            # This random, throwaway password cannot be used while NOLOGIN is set.
            cur.execute("CREATE ROLE crypto_demo_reader NOLOGIN PASSWORD %s",
                        ('Aa9!'+secrets.token_urlsafe(36),))
            cur.execute("""GRANT CONNECT ON DATABASE neondb TO crypto_demo_reader;
                GRANT USAGE ON SCHEMA public TO crypto_demo_reader;
                GRANT SELECT ON public.crypto_events, public.ml_predictions TO crypto_demo_reader;
                ALTER ROLE crypto_demo_reader SET default_transaction_read_only = on""")
        elif not exists:
            print('Snapshot verified. Reader does not exist yet. No changes.')
            return
        enabled = audit(cur)
        if mode == 'enable':
            require(not enabled, 'Already enabled. Use --test.')
            require(input('After resetting ONLY crypto_demo_reader in Neon, type RESET DONE: ')
                    == 'RESET DONE', 'Cancelled')
            cur.execute('ALTER ROLE crypto_demo_reader LOGIN')
            enabled = audit(cur)
        if mode == 'test':
            cur.execute('SHOW transaction_read_only')
            require(cur.fetchone()[0] == 'on', 'Expected a read-only session.')
            cur.execute("""SELECT (SELECT count(DISTINCT coin_id) FROM public.crypto_events),
                (SELECT count(*) FROM public.ml_predictions
                 WHERE model_version='iforest_hourly_walk_v1' AND is_anomaly)""")
            require(cur.fetchone() == (5,178), 'Unexpected demo counts.')
            print('Verified 5 coins and 178 demo flags.')
    conn.commit()
    print('Public table permissions passed. Reader login:', enabled)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    for flag in ('create','enable','test'):
        group.add_argument('--'+flag, action='store_const', dest='mode', const=flag)
    mode = parser.parse_args().mode
    host = input('Direct production hostname only: ').strip().lower()
    require(hashlib.sha256(host.encode()).hexdigest() == HOST_SHA256, 'Production hostname mismatch.')
    role = ROLE if mode == 'test' else 'neondb_owner'
    with closing(pg.connect(host=host, port=5432, dbname='neondb', user=role,
                            password=getpass(role+' password (hidden): '), sslmode='verify-full',
                            sslrootcert=certifi.where(), connect_timeout=20)) as conn:
        run(conn, mode)


if __name__ == '__main__':
    try:
        main()
    except pg.Error as exc:
        raise SystemExit('Database error: '+str(exc.pgcode or 'connection')+' (credentials hidden)') from None
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
