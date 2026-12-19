"""Local read-only Neon check. Credentials are accepted only at a hidden prompt."""
from contextlib import closing
from getpass import getpass, GetPassWarning
import hashlib
import re
import sys
import warnings
from urllib.parse import urlsplit, unquote

import certifi
import psycopg2 as pg
from scripts.demo_role import ROLE, run
from scripts.neon_production import HOST_SHA256


def parse(raw):
    if not raw.strip() or any(ord(c) < 32 for c in raw.strip()):
        raise SystemExit('EMPTY_OR_CONTROL: use right-click paste in CMD.')
    match = re.fullmatch(r"""(?:psql\s+)?(['"]?)(postgres(?:ql)?://[^\s'"]+)\1""", raw.strip())
    if not match:
        raise SystemExit('FORMAT: copy the full Neon connection string, not just the password.')
    u = urlsplit(match[2])
    if u.username != ROLE:
        raise SystemExit('ROLE: select crypto_demo_reader in the Neon Connect window.')
    host = u.hostname or ''
    if '-pooler.' in host:
        raise SystemExit('POOLING: turn connection pooling off and copy again.')
    if hashlib.sha256(host.encode()).hexdigest() != HOST_SHA256:
        raise SystemExit('HOST: this is not the expected production endpoint. No connection attempted.')
    if u.path != '/neondb' or u.port not in (None, 5432):
        raise SystemExit('DATABASE: select neondb and use the default port.')
    password = unquote(u.password or '', errors='strict')
    if not password or set(password) <= set('*•') or password.startswith('<'):
        raise SystemExit('MASKED: copy the actual connection string privately.')
    return host, password


def main():
    if not sys.stdin.isatty():
        raise SystemExit('Use an interactive CMD terminal.')
    warnings.simplefilter('error', GetPassWarning)
    try:
        host, password = parse(getpass('Paste the full Neon reader URL here (hidden), then Enter: '))
    except (ValueError, GetPassWarning, EOFError):
        raise SystemExit('INPUT: check the copied URL and use an interactive CMD terminal.') from None
    print('Endpoint, database and reader name match.')
    stage = 'CONNECT'
    try:
        # Discard all URL options. Use only the verified host, fixed role and decoded password.
        with closing(pg.connect(host=host, port=5432, dbname='neondb', user=ROLE,
                                password=password, sslmode='verify-full',
                                sslrootcert=certifi.where(), connect_timeout=30)) as conn:
            stage = 'READ_CHECK'
            print('Login successful.')
            run(conn, 'test')
    except pg.Error as error:
        message = str(error).lower()
        reason = next((label for text, label in [
            ('password authentication failed', 'PASSWORD_REJECTED'),
            ('not permitted to log in', 'LOGIN_DISABLED'),
            ('could not translate host', 'DNS'), ('timed out','TIMEOUT'),
            ('timeout', 'TIMEOUT'), ('certificate', 'CERTIFICATE'),
            ('permission denied', 'PERMISSION_DENIED'), ('ssl', 'TLS')
        ] if text in message), 'OTHER')
        raise SystemExit(f'{stage}: {reason} (SQLSTATE {error.pgcode or "unavailable"})') from None
    except ValueError as error:
        raise SystemExit(f'READ_CHECK: {error}') from None


if __name__ == '__main__':
    main()
