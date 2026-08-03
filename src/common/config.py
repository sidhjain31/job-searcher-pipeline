"""Helpers for loading the pipeline's configuration."""

import os
from pathlib import Path

import yaml
from dotenv import load_dotenv

# Absolute path to the project root, computed from THIS file's location.
# config.py lives at:  <root>/src/common/config.py
#   parents[0] = .../src/common
#   parents[1] = .../src
#   parents[2] = .../  <- project root
# This makes the path independent of where you run Python from.
PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCES_PATH = PROJECT_ROOT / "config" / "sources.yaml"


def load_sources():
    """Read config/sources.yaml and return it as a Python dict."""
    with open(SOURCES_PATH, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_adzuna_credentials():
    """Return the Adzuna API credentials from the environment.

    Reads .env into the environment (local convenience), then pulls the
    values back out. Missing keys raise KeyError on purpose — fail loud.
    """
    load_dotenv()
    return {
        "app_id": os.environ["ADZUNA_APP_ID"],
        "app_key": os.environ["ADZUNA_APP_KEY"],
    }
