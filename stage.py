"""
CapitalEdge Analytics — Local Staging Helpers

Writes raw Alpha Vantage JSON responses to disk so the transform and load
steps can read them without re-calling the API. No cloud storage required —
everything lives in LOCAL_STAGING_DIR (default: ./staging).

This replaces the Azure Blob Storage staging from the original pipeline.
"""
import json
import logging
from pathlib import Path

from . import config

log = logging.getLogger(_name_)


# ── Write ─────────────────────────────────────────────────────────────────────

def raw_dir_for_date(run_date: str = None) -> Path:
    """Return (and create) the local folder for a run date's raw JSON files."""
    run_date = run_date or config.run_date_str()
    path = Path(config.LOCAL_STAGING_DIR) / "raw" / run_date
    path.mkdir(parents=True, exist_ok=True)
    return path


def write_raw_json(ticker: str, payload: dict, run_date: str = None) -> Path:
    """Save one ticker's raw API response to disk as JSON."""
    out_path = raw_dir_for_date(run_date) / f"{ticker}.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f)
    log.info("Staged → %s", out_path)
    return out_path


def write_processed_parquet(df, run_date: str = None) -> Path:
    """Save the transformed DataFrame as Parquet for the load step to read."""
    run_date = run_date or config.run_date_str()
    processed_dir = Path(config.LOCAL_STAGING_DIR) / "processed" / run_date
    processed_dir.mkdir(parents=True, exist_ok=True)
    out_path = processed_dir / "stock_prices.parquet"
    df.to_parquet(out_path, index=False)
    log.info("Processed Parquet → %s (%d rows)", out_path, len(df))
    return out_path


# ── Read ──────────────────────────────────────────────────────────────────────

def read_raw_json(ticker: str, run_date: str = None) -> dict:
    """Load a previously staged raw JSON file for one ticker."""
    path = raw_dir_for_date(run_date) / f"{ticker}.json"
    if not path.exists():
        raise FileNotFoundError(
            f"No staged file for {ticker} on {run_date or config.run_date_str()}. "
            "Run the extract step first."
        )
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def read_processed_parquet(run_date: str = None):
    """Load the processed Parquet written by the transform step."""
    import pandas as pd

    run_date = run_date or config.run_date_str()
    path = Path(config.LOCAL_STAGING_DIR) / "processed" / run_date / "stock_prices.parquet"
    if not path.exists():
        raise FileNotFoundError(
            f"No processed Parquet for {run_date}. Run the transform step first."
        )
    return pd.read_parquet(path)


def list_staged_tickers(run_date: str = None) -> list[str]:
    """Return the tickers that have been staged (raw JSON written) for a date."""
    raw_dir = raw_dir_for_date(run_date)
    return sorted(p.stem.upper() for p in raw_dir.glob("*.json"))
----------------------------------------------------------------------------