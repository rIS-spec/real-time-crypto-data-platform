"""Check local v3 API against the Neon snapshot or use --public for Render."""
import argparse
from getpass import getpass
import os
import secrets


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check_api(client):
    def get(path):
        response = client.get(path)
        print(f'{response.status_code} {path}')
        require(response.status_code == 200, f'Check {path}')
        return response.json()

    require(get('/')['version'] == '3.0.0', 'Expected v3.0.0')
    get('/health')
    get('/crypto/health')
    require(get('/openapi.json')['info']['version'] == '3.0.0', 'Unexpected API schema')
    markets = get('/api/v1/markets')['data']
    require(len(markets) == 5 and {r['coin_id'] for r in markets} ==
            {'bitcoin', 'ethereum', 'solana', 'dogecoin', 'ripple'}, 'Expected five coins')
    require(all(r['price_usd'] > 0 and str(r['fetched_at']).startswith('2026-12-18')
                for r in markets), 'Check latest snapshot dates or prices')
    print('Five markets, latest data on 18 Dec 2026. Cache hit on repeat:',
          get('/api/v1/markets')['cached'])
    history = get('/api/v1/markets/bitcoin/history')['data']
    require(bool(history), 'Empty bitcoin history')
    get('/api/v1/markets/bitcoin/volatility')
    rows = get('/api/v1/anomalies?limit=500')['data']
    demo = [r for r in rows if r['model_version'] == 'iforest_hourly_walk_v1']
    print('Demo anomalies:', len(demo), '| Other model / unversioned:', len(rows)-len(demo))
    require(len(demo) == 178 and all(r['anomaly_score'] is not None and r['anomaly_score'] < 0
                                    for r in demo), 'Check the demo scores')
    if len(rows) != len(demo):
        print('WARNING: filter the dashboard by model_version before showing the demo count.')
    print('PASS: v3 read endpoints and December snapshot.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--public', action='store_true')
    args = parser.parse_args()
    if args.public:
        import httpx
        with httpx.Client(base_url='https://real-time-crypto-data-platform.onrender.com',
                          timeout=120) as client:
            check_api(client)
        return
    import certifi
    from psycopg2.extensions import make_dsn
    from fastapi.testclient import TestClient
    from scripts.neon_production import HOST_SHA256
    import hashlib
    host = input('Direct Neon production hostname only: ').strip().lower()
    require(hashlib.sha256(host.encode()).hexdigest() == HOST_SHA256, 'Host differs from importer')
    role = input('Neon role: ').strip()
    password = getpass('Neon password (hidden): ')
    require(role and password, 'Role and password required')
    # Only this process sees overrides. No web server is started or exposed.
    os.environ.update(DATABASE_URL_OVERRIDE=make_dsn(
        dbname='neondb', host=host, user=role, password=password, port=5432,
        sslmode='verify-full', sslrootcert=certifi.where(), connect_timeout=20,
        options='-c default_transaction_read_only=on'),
        REDIS_URL='', ENVIRONMENT='production', JWT_SECRET_KEY=secrets.token_hex(32))
    from api_service.main import app
    with TestClient(app, raise_server_exceptions=False) as client:
        check_api(client)


if __name__ == '__main__':
    try:
        main()
    except (KeyError, ValueError, TypeError) as error:
        raise SystemExit(f'Check failed: {error}') from None
