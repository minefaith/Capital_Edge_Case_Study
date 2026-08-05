"""
CapitalEdge Analytics — Shared Configuration

All secrets come from a .env file — never hard-code credentials here.
Copy the block below into a file called .env in your project root:

    ALPHA_VANTAGE_API_KEY=your_key_here
    DB_USER=postgres
    DB_PASSWORD=your_password
    DB_HOST=localhost
    DB_PORT=5432
    DB_NAME=Capital_edge_project
    TICKERS=AAPL,MSFT,GOOGL,AMZN,TSLA
"""
import os
from datetime import date
from urllib.parse import quote

from dotenv import load_dotenv

load_dotenv()


def _split_csv(value: str) -> list[str]:
    return [item.strip().upper() for item in value.split(",") if item.strip()]


# ── Alpha Vantage ─────────────────────────────────────────────────────────────
ALPHA_VANTAGE_API_KEY            = os.getenv("ALPHA_VANTAGE_API_KEY", "")
ALPHA_VANTAGE_BASE_URL           = "https://www.alphavantage.co/query"
TICKERS                          = _split_csv(os.getenv("TICKERS", "AAPL,MSFT,GOOGL,AMZN,TSLA"))
ALPHA_VANTAGE_CALLS_PER_MINUTE_LIMIT = 5  # Free tier: 5 req/min, 25 req/day

# ── Local staging (temporary scratch — not the system of record) ──────────────
LOCAL_STAGING_DIR = os.getenv("LOCAL_STAGING_DIR", "./staging")

# ── PostgreSQL ────────────────────────────────────────────────────────────────
DB_USER     = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "12345")
DB_HOST     = os.getenv("DB_HOST", "localhost")
DB_PORT     = os.getenv("DB_PORT", "5432")
DB_NAME     = os.getenv("DB_NAME", "Capital_edge_project")

STOCK_PRICES_TABLE = "stock_prices"
WATERMARK_TABLE    = "etl_watermark"


def run_date_str() -> str:
    """Logical pipeline date (YYYY-MM-DD). Override with PIPELINE_RUN_DATE env var."""
    return os.getenv("PIPELINE_RUN_DATE", date.today().isoformat())


def get_db_url() -> str:
    """SQLAlchemy-compatible PostgreSQL connection URL."""
    return (
        f"postgresql://{DB_USER}:{quote(DB_PASSWORD)}"
        f"@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    )