"""Landing helpers — wrap raw records and write them to the raw zone."""

import json

from common.config import PROJECT_ROOT

# Root of the raw landing zone: <project>/data/raw
RAW_ROOT = PROJECT_ROOT / "data" / "raw"


def build_record(source, source_job_id, raw_payload, fetched_at):
    """Wrap one raw job object in the standard envelope.

    The same four-field envelope is used for every source, so the rest of
    the pipeline can treat Adzuna, Greenhouse and Lever records uniformly.
    - source         : which source this came from ("adzuna", ...)
    - source_job_id  : the source's unique id, forced to a string so the
                       (source, source_job_id) key behaves the same everywhere
    - fetched_at     : when WE pulled it (one UTC timestamp per run)
    - raw_payload    : the untouched job object, kept whole
    """
    return {
        "source": source,
        "source_job_id": str(source_job_id),
        "fetched_at": fetched_at,
        "raw_payload": raw_payload,
    }


def write_partition(source, date_str, records):
    """Write a full day's records to data/raw/{source}/dt={date_str}/ as NDJSON.

    Opened in "w" (write) mode, so re-running for the same day REPLACES the
    file with the fresh full pull instead of appending duplicates.
    Returns the path written.
    """
    partition_dir = RAW_ROOT / source / f"dt={date_str}"
    partition_dir.mkdir(parents=True, exist_ok=True)  # exist_ok: 2nd run won't crash

    out_path = partition_dir / "jobs.ndjson"
    with open(out_path, "w", encoding="utf-8") as f:
        for rec in records:
            # ensure_ascii=False keeps non-English characters readable, not \uXXXX
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    return out_path
