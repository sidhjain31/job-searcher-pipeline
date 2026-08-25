# DECISIONS

Append-only. Newest first. Each entry: what we decided, why, and what we rejected.

> Seeded 2026-08-15 from the repository state, not from chat history. Entries
> below are reconstructed from the code, config and CLAUDE.md — the reasoning is
> inferred where it was not written down. Correct anything that is wrong, and
> add the real "why" where it is missing.

---

## 2026-08-23 — The pipeline runs itself: scheduled Databricks Workflow

**Decided:** a Databricks Job `adzuna_daily_pipeline` chains `ingest → silver → gold`
as dependent tasks on a **daily** scheduled trigger.

**Why:** a pipeline a human runs by hand isn't a pipeline. Chaining (silver depends on
ingest, gold on silver) means an early failure stops everything downstream instead of
poisoning it with stale/missing data; the daily schedule is what accumulates the history
every trend question depends on. An unattended machine has no judgment — so idempotency,
the quality gate, and clean top-to-bottom notebooks all become load-bearing.

**Rejected:** three independent jobs at the same time (gold could run before silver
finished); running manually forever (no history accrues).

---

## 2026-08 — Gold "current jobs" via a window function; marts read the current view

**Decided:** `gold_jobs_current` = the latest snapshot of each job, via
`row_number().over(partitionBy(source, source_job_id).orderBy(snapshot_date desc))`
filtered to `rn == 1`. All marts aggregate over this table.

**Why:** silver keeps one row per job *per day*, so aggregating silver directly would
count a job once per day it stayed open — inflating every total. Reducing to the latest
snapshot first gives a true "open right now" count. Building it once (not re-deriving in
each mart) keeps one version of the truth.

**Rejected:** each mart running its own `row_number()` (drift risk, disagreeing numbers).

---

## 2026-08 — Silver = daily snapshots (one row per job per day), not current-state only

**Decided:** silver grain is `(source, source_job_id, snapshot_date)`; every daily
snapshot is retained. The "current" view is derived in gold.

**Why:** reversibility / one-way doors. Keeping full history lets us always derive
current-state later (just a filter), but keeping only the latest would throw away history
we can never recover. The project's whole purpose is temporal analysis (is demand rising?
churn? posting age?), impossible without history. *Keep everything low in the stack,
filter high.*

**Rejected:** current-state silver (one row per job, keep latest) — smaller, but a
one-way door that discards the very thing we schedule daily to collect.

---

## 2026-08 — Ingestion ported to Databricks; secrets via Databricks Secrets

**Decided:** ingestion runs as a Databricks notebook (not the laptop). Adzuna keys live
in a Databricks secret scope `job_searcher`, read at runtime with `dbutils.secrets.get`
(auto-redacted in output).

**Why:** to schedule the whole pipeline in one place and remove the manual
"run locally, upload the file" seam. In the cloud there is no `.env`; the secret manager
is the platform-native equivalent, keeping keys out of code *and* out of the exported
notebooks (which are pushed to GitHub). Reading from "the environment/secret store" is the
same pattern locally and in the cloud.

**Rejected:** hardcoding keys in the notebook (would be public on GitHub); keeping
ingestion laptop-only (can't be scheduled).

---

## 2026-07 — Zero salary → null (fixed in silver; keep a valid `salary_max`)

**Decided:** convert `salary_min`/`salary_max` values of `0` to `null` in silver, nulling
only the broken column and keeping a valid counterpart.

**Why:** Adzuna uses `0` to mean "unknown". A null is a *missing* answer (ignored by
`avg`); a `0` is a *wrong* answer (a false ₹0 that poisons averages) — the fake zeros
understated average minimum salary by ~12%. Fixed in silver (the shared source of trust)
so every gold table inherits it — not in bronze (never mutate raw) and not per-mart
(don't repeat the logic). Only the broken column is nulled: discarding a valid `salary_max`
to tidy a bad `salary_min` would destroy real data.

**Rejected:** fixing in bronze (corrupts raw); leaving zeros (silently wrong dashboards);
nulling the whole salary pair (loses valid data).

---

## 2026-07 — Titles case-normalized; location deliberately NOT standardized

**Decided:** normalize titles with `initcap(trim(...))` in silver (merges "Data analyst" /
"Data Analyst"). Do **not** standardize location.

**Why:** gain-vs-cost, decided on measured evidence. Title case-fragmentation is fixable
in one cheap function call (accepting a small known cost: `SQL → Sql`) — worth it.
Location standardization needs real geographic knowledge (Kurla → Mumbai): high cost, and
measurement showed it wouldn't change rankings and that the bigger issue (31% country-only)
can't be fixed at all. Documented as a known limitation instead.

**Rejected:** standardizing location now (gold-plating for no ranking change); leaving
titles fragmented (cheap to fix, so no reason not to).

---

## 2026-07 — NDJSON bronze, Delta silver/gold; dedup on the natural key

**Decided:** bronze lands as loose newline-delimited JSON; silver and gold are Delta
tables. Dedup uses the natural key `(source, source_job_id[, snapshot_date])`.

**Why:** *loose for catching, strict for trusting.* Bronze must accept any shape the source
sends without rejecting it (NDJSON — one record per line, so one bad line loses one record,
not the file). Silver/gold need reliability: Delta gives ACID writes, schema enforcement,
and SQL. The key includes `source` because ids are unique only *within* a source
(Adzuna 123 ≠ Lever 123).

**Rejected:** a strict/typed bronze (would reject weird raw data); `source_job_id` alone
as the key (cross-source collisions).

---

## 2026-07 — The wrapper envelope (source-neutral schema)

**Decided:** every raw job is wrapped as `{source, source_job_id, fetched_at, raw_payload}`,
with the untouched source object sealed inside `raw_payload`.

**Why:** a consistent envelope around inconsistent payloads. Adzuna, Greenhouse and Lever
return wildly different JSON; wrapping gives every record the same four outer fields so the
pipeline handles all three uniformly, while the messy source-specific data stays whole and
untouched inside. This is what lets one silver schema serve all sources later.

**Rejected:** storing each source's raw object bare (no common handle, can't mix sources,
no provenance/`fetched_at`).

---

## Reconstructed entries (pre-cloud, 2026-08-15 seed)

> The entries below were auto-reconstructed from repo state *before* the cloud migration.
> Where they overlap the dated entries above, the above is authoritative — e.g. secrets now
> also use **Databricks Secrets** in the cloud, and the project has deliberately moved past
> the plain-Python Week-1 constraint (silver/gold are PySpark on Databricks).

## Undated (reconstructed) — Sources are declared in config, not in code

**Decided:** `config/sources.yaml` holds the source definitions (country,
`results_per_page`, `max_pages`, the list of queries). Adding or changing a
source means editing that file, not the ingestion code.

**Why:** The file says so in its own header comment: *"Adding or changing a
source later = editing THIS file, not the code."* Keeps query tuning out of the
code path and reviewable on its own.

**Rejected:** Hard-coding queries and paging limits inside `adzuna.py`.

---

## Undated (reconstructed) — One source first; Greenhouse and Lever are stubs

**Decided:** `src/ingestion/adzuna.py` is implemented (2,621 bytes).
`greenhouse.py` and `lever.py` exist but are **empty (0 bytes)**.

**Why:** CLAUDE.md: *"Start with ONE source (Adzuna), one file. Do not build all
three at once."* The empty files reserve the shape without pretending to work.

---

## Undated (reconstructed) — Secrets live in `.env` only

**Decided:** `ADZUNA_APP_ID` and `ADZUNA_APP_KEY` are read from `.env` via
`python-dotenv`; `.env` is gitignored.

**Why:** CLAUDE.md: *"Write secrets (API keys) into code — NEVER."*

---

## Undated (reconstructed) — Plain-Python dependency set for ingestion

**Decided:** `requirements.txt` is `requests`, `PyYAML`, `python-dotenv` and
their transitive deps. No Spark, no Airflow, no dataframe library.

**Why:** CLAUDE.md Week 1 constraint: *"Plain Python. NO Spark, NO Airflow, NO
dashboard yet."*

**Note:** `notebooks/silver_adzuna.ipynb` and `gold_adzuna.ipynb` are Databricks
PySpark notebooks committed later. They run on Databricks, not from this
requirements set — so the constraint holds for the local pipeline, but the
project has clearly moved past Week 1. See PROGRESS.md.
