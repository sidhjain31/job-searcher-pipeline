# Job Market Intelligence Pipeline

An end-to-end data pipeline that ingests **live job postings** and turns them into
analytics-ready tables — built to track the **Indian data-jobs market over time**.
It runs on **Databricks** (PySpark + Delta Lake, medallion architecture) and
**runs itself daily**, accumulating history with every run.

> This is a learning project built deliberately: the goal was to be able to defend
> *every* design decision, not just make it work. The reasoning behind each choice
> lives in [DECISIONS.md](DECISIONS.md).

---

## What the data revealed

The point of a pipeline is the answers it produces. From the Adzuna (India) feed:

- **Accenture is the #1 hirer of data roles** in this dataset (20 open data roles in
  the latest snapshot) — followed by a long tail of consultancies and product firms.
- **The source mis-encodes salary.** Adzuna records an *unknown* minimum salary as a
  literal `0`. Left uncorrected, those fake zeros dragged the reported average minimum
  salary **~12% below the truth** (₹7.1L reported vs **₹8.1L** actual). Caught only
  because aggregating in the gold layer made the distortion visible — then fixed by
  converting `0 → null` in silver.
- **Market churn is measurable.** Across two snapshots six days apart, **~244 of ~300
  jobs persisted** (a stable core), with **~56 new** and **~56 dropped** — a turnover
  signal that exists *only* because the pipeline keeps daily history.
- **Location data is thin.** **~31% of postings give only "India"** with no city, and
  city names fragment across neighbourhoods — a real limitation, measured and documented
  rather than papered over.

*(These are snapshots of a live market and shift over time.)*

---

## Architecture

Medallion (**bronze → silver → gold**), fully on Databricks, scheduled daily.

```
Adzuna API
  │   ingest_adzuna  (Databricks notebook: keys from Databricks Secrets, paced, resilient)
  ▼
BRONZE   raw NDJSON in a Unity Catalog volume, partitioned by date
  │      /Volumes/.../raw_jobs/adzuna/dt=YYYY-MM-DD/          ← raw & untouched
  ▼
SILVER   Delta table — flattened, typed, deduped per (job, day), cleaned, quality-gated
  │      one row per job per daily snapshot                    ← full history kept
  ▼
GOLD     gold_jobs_current  (latest snapshot per job, via a row_number() window)
         + marts: by company / by location / by title         ← analytics-ready
```

A scheduled **Databricks Workflow** (`adzuna_daily_pipeline`) runs
`ingest → silver → gold` as a dependency chain every day.

---

## Stack

| Layer | Tools |
|---|---|
| Ingestion | Python (`requests`), config-driven (YAML), secrets in `.env` / **Databricks Secrets** |
| Transformation | **PySpark** on **Databricks** |
| Storage | **Delta Lake** (lakehouse, medallion) |
| Orchestration | **Databricks Workflows** (daily schedule) |
| Version control | Git / GitHub |

---

## Data quality — the part that matters

Every layer defends itself, because a scheduled pipeline runs unattended:

- **Idempotent by design.** Re-runs *replace*, never duplicate — partition overwrite in
  bronze, `dropDuplicates` on the natural key `(source, source_job_id, snapshot_date)` in
  silver. Run it once or five times, same result.
- **A quality gate in silver.** Hard `assert`s for *broken contracts* (null keys, unparsed
  dates, surviving zero-salaries) that **stop** the pipeline; logged notes for *expected
  gaps* (missing salary/company) that don't — avoiding alert fatigue.
- **Confidence columns.** Every average ships beside a `jobs_with_salary` count, so a
  "₹24L average" built from a single job can't masquerade as a market signal.
- **Documented limitations in metadata.** Known caveats live in the table itself
  (`COMMENT ON TABLE`), so they travel with the data — not buried in a notebook.

---

## Known limitations (deliberate, documented)

- **Location & titles are un-standardized free text** — cities fragment across
  neighbourhoods; ~31% of rows are country-only. Impact was *measured*; it doesn't change
  rankings, so standardization was skipped as not worth the cost (see DECISIONS.md).
- **Single source (Adzuna)** so far — Greenhouse and Lever are next.
- **Cross-board entity resolution** (same real job on two boards) is a gold-layer problem,
  deferred until multiple sources exist.

---

## Running it

- **Local bronze (plain Python):** `python src/ingestion/run_ingestion.py`
- **Cloud pipeline:** the Databricks Workflow `adzuna_daily_pipeline` runs the three
  notebooks in `notebooks/` daily.
- **Secrets:** `.env` locally (gitignored); Databricks secret scope `job_searcher` in the cloud.

---

## Roadmap

Greenhouse + Lever → cross-board dedup → LLM enrichment of descriptions (skills, experience,
work-mode) → dashboard → Azure.

## Design decisions

See **[DECISIONS.md](DECISIONS.md)** for the reasoning behind each real choice — why daily
snapshots, why `0 → null`, why *not* standardize location, why the wrapper envelope, and more.
