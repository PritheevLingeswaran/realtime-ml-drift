from __future__ import annotations

import argparse
import os

from src.api.app import run_api


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run the API and the stream together.")
    p.add_argument("--config", default=None)
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    # One process on purpose: model, windows and drift state live in memory. Two processes would
    # each see different state and overwrite each other's snapshot.
    os.environ["START_BACKGROUND_STREAM"] = "true"
    run_api(config_path=args.config)
