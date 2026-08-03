"""Entry point — run every configured source's ingestion.

Run it with:  python src/ingestion/run_ingestion.py
"""

import sys
from pathlib import Path

# Bootstrap: put src/ on the import path so `from ingestion...`/`from common...`
# work when this file is run directly as a script (not just imported).
# run_ingestion.py lives at <root>/src/ingestion/, so parents[1] == <root>/src.
SRC = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SRC))

from ingestion.adzuna import ingest_adzuna  # noqa: E402 (import after path bootstrap)


def run():
    """Run each source in turn. One source failing must not stop the others."""
    # Add ("greenhouse", ingest_greenhouse) and ("lever", ingest_lever) here later.
    sources = [
        ("adzuna", ingest_adzuna),
    ]

    for name, ingest in sources:
        try:
            ingest()
        except Exception as e:
            # Broad on purpose: quarantine a whole failed source, keep the rest running.
            print(f"ERROR: source '{name}' failed entirely ({e}) - continuing to next source")


if __name__ == "__main__":
    run()
