# I&C Laundry Management System

I&C Laundry is a centralized management system for the Main, Calzada, and Nasugbu laundry branches. It manages customer records, laundry orders, payments, service statuses, and inventory, with analytics and AI-assisted decision support for branch operations.

## Documentation

- [ETL Stage 1: Data Extraction](docs/extraction/extraction.md)
- [ETL Stage 2: Data Transformation](docs/Transform/transformation.md)
- [ETL Stage 3: Data Load](docs/Load/Load.md)

## Local business dashboard

The read-only business dashboard uses the published daily summaries in
`analytics.daily_branch_summary` to monitor branch sales, cash flow, laundry
volume, order release rate, customer activity, and branch performance. Use the
date and branch filters to compare operating periods. The dashboard shows
business metrics rather than ETL rows or pipeline metadata.

1. Set `SOURCE_DATABASE_URL` in the local `.env` file and make sure its role can
   read `analytics.daily_branch_summary` and `public.branches`.
2. From the repository root, run:

   ```powershell
   python -m pipeline.dashboard
   ```

3. Open <http://127.0.0.1:8765>. Press Ctrl+C in the terminal to stop it.

The dashboard reads the loaded summaries directly; it does not use the CSV
export or read live order records. Order value follows order creation dates,
while collections and expenses use their recorded dates. Customer activity is
averaged per active branch-day because daily distinct customer counts cannot be
added into a period-wide unique-customer total.
