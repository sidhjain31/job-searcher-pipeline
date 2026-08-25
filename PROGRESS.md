# PROGRESS

Last updated: 2026-08-23

## Where the project stands

A **job-market intelligence pipeline** on Databricks. It ingests live job postings,
lands them raw, and transforms them into analytics-ready Delta tables via a medallion
architecture (bronze → silver → gold). It **runs itself daily** as a scheduled
Databricks Workflow and accumulates history.

Single source so far (**Adzuna**, India). Greenhouse and Lever are next.

---

## Done

- **Bronze — cloud ingestion** (`notebooks/ingest_adzuna.ipynb`): fetches Adzuna in
  Databricks, keys from **Databricks Secrets** (`job_searcher` scope), lands raw NDJSON
  to a Unity Catalog volume partitioned by date (`adzuna/dt=YYYY-MM-DD/`). Paced,
  resilient, idempotent (replace-the-day).
  - Original plain-Python version still in `src/ingestion/` (config-driven, `.env`).
- **Silver** (`notebooks/silver_adzuna.ipynb`): reads partitioned bronze (all days),
  flattens nested payload, adds `snapshot_date`, dedups per (job, day), casts timestamps,
  cleans data-quality issues (zero-salary → null, title case-normalize), runs a quality
  gate (asserts for bugs, logged notes for expected gaps). Delta, partitioned by
  `snapshot_date`.
- **Gold** (`notebooks/gold_adzuna.ipynb`): `gold_jobs_current` (latest snapshot per job
  via a `row_number()` window) + marts `gold_jobs_by_company / _location / _title`, with
  confidence counts and documented limitations in table metadata.
- **Orchestration**: Databricks Job `adzuna_daily_pipeline` chains ingest → silver → gold
  as dependent tasks on a **daily** schedule. Test-run: all green.
- **History**: multiple daily snapshots accumulating; churn measurable
  (~244 stable / ~56 new / ~56 dropped across two snapshots).
- **Backup**: all notebooks + code on GitHub (`sidhjain31/job-searcher-pipeline`).
- **Docs**: `README.md` (findings-first), `DECISIONS.md` (reasoning per choice),
  `docs/week1_adzuna_explained.md` (bronze design write-up).

---

## In progress

Nothing open — docs just committed.

---

## Next

1. **Role-lean addition** — DA: a Power BI dashboard on the gold tables; or
   DE: a star schema (`fact_jobs` + dims) plus tests (pytest/chispa).
2. **Greenhouse + Lever** — add as their own blocks; the source-neutral schema means
   they flow through the same silver/gold code.
3. **LLM enrichment** — parse the `description` field (skills, experience, work-mode);
   embeddings for job↔résumé matching and cross-board dedup.
4. **Azure** — mirror to Azure Databricks / ADLS (biggest DE keyword gap).

---

## Known / open items

- **Single source (Adzuna)** — cross-board questions blocked until Greenhouse + Lever exist.
- **Location & titles are un-standardized free text** — measured, doesn't change rankings,
  documented as a limitation rather than fixed (see DECISIONS.md).
- **Free Edition** — the one-time setup PAT (`cli-secret-setup`) can be deleted; it has
  done its job (auto-expires anyway).
- CLAUDE.md's "Week 1: no Spark" framing is intentionally superseded — the project moved to
  PySpark/Databricks by design.
