# I&C Laundry ETL Pipeline

This repository implements a batch ETL pipeline for I&C Laundry's branch reporting. It reads operational records from Supabase PostgreSQL, transforms them into daily branch summaries, validates the results, and publishes approved batches to `analytics.daily_branch_summary`. A local, read-only dashboard displays the published business metrics.

The pipeline has three stages:

1. **Extract** the required columns from `public.branches`, `public.customers`, `public.orders`, `public.payments`, and `public.expenses` into temporary PostgreSQL tables using one read-only, repeatable-read snapshot.
2. **Transform** the staged records into daily branch reporting rows. Unsafe records are quarantined according to the documented tolerance policy; extraction and transformation do not modify the source records.
3. **Load** the approved batch into `analytics.daily_branch_summary` with a set-based upsert. The load validates the batch, records lineage and publication metadata, and commits the publication atomically. Failed or held batches leave the previous publication in place.

The same stages run together in one session so temporary data can be handed from one stage to the next. The pipeline supports a manual run and an optional Supabase Cron schedule. The dashboard reads the published summaries; it does not read live orders or the CSV export.

## Requirements

- Python 3.10 or newer
- A Supabase PostgreSQL project with the source tables and required permissions
- Network access to the database
- For scheduled runs: the `pg_cron` extension enabled in Supabase

## Set up a local environment

From the repository root, create and activate a virtual environment, then install the two external Python dependencies:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install "psycopg[binary]" python-dotenv
```

On macOS or Linux, activate the environment with `source .venv/bin/activate` after creating it with `python3 -m venv .venv`.

Create the local environment file from the example:

```powershell
Copy-Item .env.example .env
```

Set these values in `.env`:

| Variable | Purpose |
| --- | --- |
| `SOURCE_DATABASE_URL` | PostgreSQL connection string used by the pipeline and dashboard. Replace the example password locally; never commit this value. |
| `DATABASE_SIZE_LIMIT_MB` | Supabase database size limit in MB used by the manual load's capacity check. |

The manual ETL run needs the database access described in the stage documentation: it reads the five source tables and writes the reporting table and restricted ETL metadata. The current project configuration uses the `postgres` account for manual and scheduled pipeline runs. The dashboard only needs `SELECT` access to `analytics.daily_branch_summary` and `public.branches`.

## Prepare the database

Before the first full run, have a database administrator apply the one-time target-table, index, and restricted `etl_ops` metadata setup documented in [Stage 3: Data Load](docs/Load/Load.md). The scheduled handover functions and Cron job are installed separately; see the scheduling section below. The pipeline does not create or migrate its permanent reporting tables during a daily load.

Set up extraction logging once:

```powershell
python -m pipeline.extraction --setup-logs
```

Then check the connection without running the full ETL:

```powershell
python -m pipeline.connection
```

## Run the ETL pipeline

Run all three stages from the repository root:

```powershell
python -m pipeline.load
```

The command shows the current stage and then prints the outcome and any next steps. It returns exit code `0` when data is published, `2` when a batch is held for manual review, and `1` when it fails or is rejected. Add `--verbose` to print detailed stage output while the pipeline runs:

```powershell
python -m pipeline.load --verbose
```

Each manual run saves its full output under `logs/etl-run-<date>-<time>.log`. A successful publication also exports the published rows to `exports/daily_branch_summary-<date>-<time>.csv`. These generated files and the local `.env` are excluded from Git.

## Schedule daily runs (optional)

The scheduled pipeline runs daily at **01:00 Asia/Manila**. If the Supabase Cron timezone is UTC, the equivalent expression is `0 17 * * *`. Enable `pg_cron`, configure the scheduled handover and database setup as described in [Stage 3: Data Load](docs/Load/Load.md), and then use:

```powershell
python -m pipeline.scheduling setup
python -m pipeline.scheduling status
python -m pipeline.scheduling enable
```

`setup` installs the job in a disabled state. Review its status before enabling it. Other useful commands are:

```powershell
python -m pipeline.scheduling run       # Run the scheduled pipeline once now
python -m pipeline.scheduling disable   # Disable the Cron job
python -m pipeline.scheduling diagnose  # Inspect recent stage outcomes
```

The scheduled job runs extraction, transformation, and load together; there is no separate load schedule because its input is session-local.

## Dashboard

The local dashboard is read-only and displays sales, collections, expenses, laundry volume, release rates, customer activity, and branch comparisons from the published summaries.

```powershell
python -m pipeline.dashboard
```

Open <http://127.0.0.1:8765> in a browser. Use the date and branch filters to compare reporting periods, and press Ctrl+C in the terminal to stop the server. Order value follows order creation dates; collections and expenses use their recorded dates. Customer activity is averaged per active branch-day because daily distinct-customer counts cannot be added into a period-wide unique-customer total.

## Operations and recovery

- `python -m pipeline.load --flush-logs` retries delivery of queued load-log metadata without republishing a batch.
- `python -m pipeline.extraction --flush-logs` retries delivery of queued extraction-log metadata.
- `python -m pipeline.quarantine` lists quarantined records. Use `python -m pipeline.quarantine --fix` to review and correct eligible records, then run the pipeline again.
- A held or rejected run does not publish a partial batch. Resolve the reported issue and start a new full run; the pipeline uses a fresh extraction snapshot.

## Documentation

- [Stage 1: Data Extraction](docs/extraction/extraction.md) — source contract, snapshot, validation, logs, and scheduled extraction
- [Stage 2: Data Transformation](docs/Transform/transformation.md) — transformations, profiling, quarantine policy, validation, and handover
- [Stage 3: Data Load](docs/Load/Load.md) — target tables, load strategy, checks, transactions, logging, scheduling, and recovery
