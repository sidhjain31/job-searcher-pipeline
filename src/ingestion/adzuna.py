"""Adzuna ingestion — fetch raw job postings from the Adzuna API."""

import time
from datetime import datetime, timezone

import requests

from common.config import load_sources, load_adzuna_credentials
from common.io import build_record, write_partition

# Adzuna's search endpoint. {country} and {page} are filled in per request.
BASE_URL = "https://api.adzuna.com/v1/api/jobs/{country}/search/{page}"

# Small pause between API calls so we don't trip Adzuna's rate limit (429).
PACE_SECONDS = 1.0


def fetch_page(query, page, country, results_per_page, creds):
    """Fetch ONE page of ONE query from Adzuna and return the parsed JSON."""
    url = BASE_URL.format(country=country, page=page)
    params = {
        "app_id": creds["app_id"],
        "app_key": creds["app_key"],
        "results_per_page": results_per_page,
        "what": query,
    }

    # Safe log only: search term + page. NEVER the full url (it holds the key).
    print(f"fetching '{query}', page {page} ...")

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()  # fail loud on 401 / 429 / 500 etc.
    return response.json()


def ingest_adzuna():
    """Fetch every configured query/page and land it as raw NDJSON on disk."""
    cfg = load_sources()["adzuna"]
    creds = load_adzuna_credentials()

    # ONE timestamp for the whole run: stamps every record AND names the folder.
    fetched_at = datetime.now(timezone.utc).isoformat()
    date_str = fetched_at[:10]  # "YYYY-MM-DD" sliced from the same timestamp

    records = []
    failures = 0
    for query in cfg["queries"]:
        for page in range(1, cfg["max_pages"] + 1):
            try:
                data = fetch_page(query, page, cfg["country"], cfg["results_per_page"], creds)
            except requests.RequestException as e:
                # One page failing must not kill the run — log loudly, skip, carry on.
                failures += 1
                print(f"WARNING: '{query}' page {page} failed ({e}) - skipping")
                continue

            for job in data.get("results", []):
                # Adzuna-specific knowledge lives here: its id is at job["id"].
                records.append(build_record("adzuna", job["id"], job, fetched_at))

            time.sleep(PACE_SECONDS)  # be polite between calls

    out_path = write_partition("adzuna", date_str, records)
    print(f"landed {len(records)} records -> {out_path}")
    if failures:
        print(f"WARNING: {failures} page(s) failed - partition {date_str} is INCOMPLETE, "
              f"do not trust it as a full day")
    return out_path
