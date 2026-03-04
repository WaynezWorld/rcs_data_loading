#!/usr/bin/env python3
"""
Standalone Data Loading Script

Connects to Snowflake, loads revenue data (full or delta), and saves to CSV.

Usage
-----
# Full load — pull all available data:
python run_data_loading.py --mode full

# Delta load — only pull new records since last checkpoint:
python run_data_loading.py --mode delta

# Use a custom config file:
python run_data_loading.py --config config/local.yml --mode delta

# Override output path:
python run_data_loading.py --mode full --output results/my_raw_data.csv

# Test connection only (no data extraction):
python run_data_loading.py --test-connection
"""

import sys
import argparse
import logging
from pathlib import Path
from datetime import datetime

project_root = Path(__file__).resolve().parent
sys.path.insert(0, str(project_root))

import pandas as pd

from rct_forecast.config.config_manager import ConfigManager
from rct_forecast.data_loading.snowflake_loader import SnowflakeLoader
from rct_forecast.utils.logging_utils import setup_logging


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load revenue data from Snowflake and save to CSV."
    )
    parser.add_argument(
        "--config", type=str, default="config/default.yml",
        help="Path to YAML config file (default: config/default.yml)",
    )
    parser.add_argument(
        "--mode", type=str, choices=["full", "delta"], default="delta",
        help="Load mode: 'full' or 'delta' (default: delta)",
    )
    parser.add_argument(
        "--output", type=str, default=None,
        help="Output CSV path (overrides config output.raw_data_file)",
    )
    parser.add_argument(
        "--test-connection", action="store_true", dest="test_connection",
        help="Test Snowflake connection and exit without loading data",
    )
    parser.add_argument(
        "--limit", type=int, default=None,
        help="Limit rows fetched (useful for testing)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    # ── Configuration ─────────────────────────────────────────────────────
    config = ConfigManager(config_path=args.config)
    logger = setup_logging(config)
    logger.info("Data Loading Script")
    logger.info("  Config : %s", args.config)
    logger.info("  Mode   : %s", args.mode)

    # ── Loader ────────────────────────────────────────────────────────────
    loader = SnowflakeLoader(config)

    # ── Test connection only ───────────────────────────────────────────────
    if args.test_connection:
        logger.info("Testing Snowflake connection...")
        try:
            loader.connect()
            logger.info("Connection successful.")
            loader.close()
        except Exception as exc:
            logger.error("Connection failed: %s", exc)
            return 1
        return 0

    # ── Connect ────────────────────────────────────────────────────────────
    try:
        loader.connect()
        logger.info("Connected to Snowflake.")
    except Exception as exc:
        logger.error("Failed to connect to Snowflake: %s", exc)
        return 1

    # ── Load data ──────────────────────────────────────────────────────────
    try:
        if args.mode == "full":
            logger.info("Running full data load...")
            df = loader.load_data(limit=args.limit)
        else:
            logger.info("Running delta load...")
            df = loader.load_delta(limit=args.limit)

        logger.info("Loaded %d rows x %d columns.", *df.shape)

    except Exception as exc:
        logger.error("Data load failed: %s", exc, exc_info=True)
        loader.close()
        return 1
    finally:
        loader.close()

    if df.empty:
        logger.warning("No data returned — nothing to save.")
        return 0

    # ── Save output ────────────────────────────────────────────────────────
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    default_output = config.get("output.raw_data_file", f"results/raw_data_{ts}.csv")
    output_path = Path(args.output or default_output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    df.to_csv(output_path, index=False)
    logger.info("Data saved: %s", output_path)

    # ── Summary ────────────────────────────────────────────────────────────
    logger.info("Column summary:")
    for col in df.columns:
        logger.info("  %-40s  dtype=%-10s  nulls=%d", col, str(df[col].dtype), df[col].isna().sum())

    logger.info("Data loading complete.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
