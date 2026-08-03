# Notebooks (PySpark / Databricks)

The transformation layers run on Databricks (Free Edition, serverless) in PySpark,
writing Delta tables in the medallion architecture.

Export each notebook from Databricks (**File → Export → IPython Notebook (.ipynb)**)
and drop it here:

- `silver_adzuna.ipynb` — bronze → silver: flatten nested `raw_payload`, rename to a
  source-neutral schema, dedupe on `(source, source_job_id)`, cast timestamps,
  clean data-quality issues (zero-salary → null, title case-normalization), and a
  quality gate (hard `assert` for bugs, logged notes for expected gaps).
  Writes `workspace.default.jobs_silver`.
- `gold_adzuna.ipynb` — silver → gold marts: `gold_jobs_by_company`,
  `gold_jobs_by_location`, `gold_jobs_by_title`. Each carries a `jobs_with_salary`
  confidence count alongside averages, and documents known limitations as
  `COMMENT ON TABLE` metadata.
