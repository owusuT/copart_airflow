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
