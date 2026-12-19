# Local deployment and verification

Run these commands from the repository root with Docker Desktop or Docker Engine and Compose available.

```sh
docker compose up --build -d
docker compose ps -a
docker compose logs airflow
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags show copart_scraping_pipeline
```

The prepare-db container exits after ensuring the metadata database exists. The Airflow container uses Chromium and the matching Debian driver installed in its image. Enable the DAG in the UI at http://localhost:8081. Successful mapped tasks report committed observations for one yard. An unrecognized page or stalled next page fails that yard.

Inspect the observation types after the first prepare_yards task succeeds.

```sh
docker compose exec postgres psql -U postgres -d postgres -c '\d+ public.copart_yard_observations'
```

The compose credentials and loopback ports are for local development. Keep the existing Postgres 13 volume when upgrading this workflow. If your Airflow metadata database has already been upgraded beyond 2.10, use a fresh metadata database for this deployment. The auction database can be reused independently.

For fixture tests, install requirements in a compatible Python environment and run `python -m unittest discover -s tests -v`. To include the PostgreSQL test, set `COPART_TEST_DSN` to a disposable database connection string. The test uses a temporary schema and rolls it back or drops it on completion.

## Seven-day Supabase archive

The hourly Airflow DAG `copart_weekly_retention` archives rows from
`public.copart_yard_observations` 168 hours after their latest scrape. Each
gzip file contains UTF-8 JSON Lines, one complete database row per line.
The job checks the Drive folder, file size and SHA-256 before deleting matching
rows. Concurrently changed observations stay eligible for a later export.

1. Deploy `dags/copart_archive.py` to the same Airflow DAG directory as
   `ETlcopart.py`. The DAG starts paused.
2. In Airflow Admin > Connections, create a Postgres connection named
   `copart_archive_supabase`. Use the **Copart** project's Supabase Connect
   details, including the database name, username, host, port and password.
   Set Extra to `{"sslmode":"require"}`. The role needs SELECT and DELETE on
   the observations table. Confirm this is the live observations table and
   review any live delete triggers or cascading foreign keys before enabling.
3. Create a Google OAuth desktop client with the Drive API enabled and
   authorize offline access for a Google account with Editor access to the
   copart-airflow folder. The token needs Drive access to that existing folder.
   In Airflow, create a Generic connection named `copart_archive_drive`.
   Put the OAuth client ID in Login, its secret in Password, and
   `{"refresh_token":"YOUR_REFRESH_TOKEN"}` in Extra.
4. Unpause `copart_weekly_retention` and trigger a run. Check its task log for
   the verified Drive file ID and removed-row count if any rows were eligible.
   Download a file from the folder and open it with a gzip-capable tool to
   inspect the JSON Lines. Monitor failed runs and available Supabase and Drive
   space. Other tables and Storage buckets have separate retention needs.
