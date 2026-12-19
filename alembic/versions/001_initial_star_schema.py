"""Initial star schema migration executing warehouse/create_tables.sql."""

from pathlib import Path

from alembic import op

revision = "001_initial_star_schema"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    sql_path = Path(__file__).resolve().parents[2] / "warehouse" / "create_tables.sql"
    op.execute(sql_path.read_text(encoding="utf-8"))


def downgrade() -> None:
    for table in (
        "price_alerts",
        "watchlist",
        "users",
        "fact_anomalies",
        "fact_daily_market",
        "fact_hourly_market",
        "fact_crypto_prices",
        "data_quality_logs",
        "ml_predictions",
        "pipeline_logs",
        "crypto_events",
        "dim_date",
        "dim_coin",
    ):
        op.execute(f"DROP TABLE IF EXISTS {table} CASCADE;")
