"""Shared database connection helpers for Streamlit pages (supports .env, env vars, and st.secrets)."""

import os
from pathlib import Path
from urllib.parse import quote_plus

import psycopg2
from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()


def _has_streamlit_secrets() -> bool:
    candidates = [
        Path.home() / ".streamlit" / "secrets.toml",
        Path("/app/.streamlit/secrets.toml"),
        Path(".streamlit/secrets.toml"),
    ]
    return any(p.is_file() for p in candidates)


def _resolve_db_config() -> dict:
    # Prefer environment variables / .env first (avoids Streamlit "No secrets files found" banner)
    if os.environ.get("POSTGRES_USER") and os.environ.get("POSTGRES_PASSWORD"):
        return {
            "host": os.environ.get("POSTGRES_HOST", "localhost"),
            "port": os.environ.get("POSTGRES_PORT", "5432"),
            "database": os.environ.get("POSTGRES_DB", "data_platform"),
            "user": os.environ.get("POSTGRES_USER", ""),
            "password": os.environ.get("POSTGRES_PASSWORD", ""),
            "sslmode": os.environ.get("POSTGRES_SSLMODE", "disable"),
        }

    # Fall back to Streamlit Cloud secrets.toml only if the file actually exists
    if _has_streamlit_secrets():
        import streamlit as st

        if "database" in st.secrets:
            db = st.secrets["database"]
            return {
                "host": db["host"],
                "port": db["port"],
                "database": db["database"],
                "user": db["user"],
                "password": db["password"],
                "sslmode": db.get("sslmode", "require"),
            }

    return {
        "host": os.environ.get("POSTGRES_HOST", "localhost"),
        "port": os.environ.get("POSTGRES_PORT", "5432"),
        "database": os.environ.get("POSTGRES_DB", "data_platform"),
        "user": os.environ.get("POSTGRES_USER", ""),
        "password": os.environ.get("POSTGRES_PASSWORD", ""),
        "sslmode": os.environ.get("POSTGRES_SSLMODE", "disable"),
    }


def get_connection():
    cfg = _resolve_db_config()
    return psycopg2.connect(
        host=cfg["host"],
        port=cfg["port"],
        dbname=cfg["database"],
        user=cfg["user"],
        password=cfg["password"],
        sslmode=cfg["sslmode"],
    )


def get_engine():
    cfg = _resolve_db_config()
    user = quote_plus(str(cfg["user"]))
    password = quote_plus(str(cfg["password"]))
    url = (
        f"postgresql+psycopg2://{user}:{password}"
        f"@{cfg['host']}:{cfg['port']}/{cfg['database']}"
        f"?sslmode={cfg['sslmode']}"
    )
    return create_engine(url, pool_pre_ping=True)
