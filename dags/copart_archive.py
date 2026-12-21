"""Archive a batch of Copart observations after verifying its Google Drive file."""
import gzip
import hashlib
import io
import logging
from contextlib import closing
from datetime import timedelta

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook

FOLDER = "134WpDKz2LHi51_gOQLtGCX5_JsVL1Vgs"
FILES = "https://www.googleapis.com/drive/v3/files"


def drive_session():
    auth = BaseHook.get_connection("copart_archive_drive")
    response = requests.post(
        "https://oauth2.googleapis.com/token",
        data={"grant_type": "refresh_token", "client_id": auth.login,
              "client_secret": auth.password, "refresh_token": auth.extra_dejson["refresh_token"]},
        timeout=30,
    )
    response.raise_for_status()
    session = requests.Session()
    session.headers["Authorization"] = "Bearer " + response.json()["access_token"]
    return session


def upload_verified(session, rows):
    raw = ("\n".join(rows) + "\n").encode("utf-8")
    payload = gzip.compress(raw, mtime=0)
    digest = hashlib.sha256(payload).hexdigest()
    name = f"copart_yard_observations-{digest}.jsonl.gz"
    existing = session.get(FILES, params={
        "q": f"'{FOLDER}' in parents and name = '{name}' and trashed = false",
        "fields": "files(id)", "pageSize": 1,
    }, timeout=30)
    existing.raise_for_status()
    matches = existing.json()["files"]
    if matches:
        file_id = matches[0]["id"]
    else:
        upload = session.post("https://www.googleapis.com/upload/drive/v3/files",
                              params={"uploadType": "resumable"},
                              json={"name": name, "parents": [FOLDER], "mimeType": "application/gzip"},
                              timeout=30)
        upload.raise_for_status()
        result = session.put(upload.headers["Location"], data=io.BytesIO(payload),
                             headers={"Content-Type": "application/gzip"}, timeout=120)
        result.raise_for_status()
        file_id = result.json()["id"]
    check = session.get(f"{FILES}/{file_id}", params={
        "fields": "parents,trashed,size,sha256Checksum",
    }, timeout=30)
    check.raise_for_status()
    meta = check.json()
    if (meta.get("trashed") is not False or FOLDER not in meta.get("parents", [])
            or meta.get("sha256Checksum") != digest or meta.get("size") != str(len(payload))):
        raise ValueError(f"Drive verification failed for {file_id}")
    return file_id


@dag(dag_id="copart_weekly_retention", schedule="@hourly", catchup=False, max_active_runs=1,
     start_date=pendulum.datetime(2025, 1, 1, tz="UTC"), is_paused_upon_creation=True,
     default_args={"retries": 2, "retry_delay": timedelta(minutes=5)})
def retention():
    @task(execution_timeout=timedelta(minutes=50))
    def archive():
        hook = PostgresHook(postgres_conn_id="copart_archive_supabase")
        with closing(hook.get_conn()) as conn, conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            capacity = int(Variable.get("copart_database_capacity_bytes", default_var="2000000000"))
            trigger = float(Variable.get("copart_archive_trigger_ratio", default_var="0.80"))
            target = float(Variable.get("copart_archive_target_ratio", default_var="0.70"))
            if capacity <= 0 or not 0 < target < trigger < 1:
                raise ValueError("Archive settings require positive capacity and 0 < target < trigger < 1")
            cur.execute("SELECT pg_database_size(current_database())")
            pressure = cur.fetchone()[0] >= capacity * trigger
            cur.execute("SELECT now(), now() - interval '168 hours'")
            started, weekly_cutoff = cur.fetchone()
            cutoff = started if pressure else weekly_cutoff
            logging.info("Storage pressure archive=%s, capacity=%d", pressure, capacity)
            conn.commit()
            with drive_session() as session:
                while True:
                    cur.execute("""
                        SELECT to_jsonb(o)::text FROM public.copart_yard_observations o
                        WHERE scraped_at <= %s
                        ORDER BY scraped_at, yard_id, auction_date, lot_number LIMIT 1000
                    """, (cutoff,))
                    rows = [row[0] for row in cur.fetchall()]
                    conn.commit()
                    if not rows:
                        if pressure:
                            logging.warning("No eligible Copart observations remain; database may contain other data")
                        break
                    file_id = upload_verified(session, rows)
                    cur.execute("""
                        DELETE FROM public.copart_yard_observations o
                        USING jsonb_array_elements(%s::jsonb) AS archived(value)
                        WHERE o.yard_id = (value->>'yard_id')::integer
                          AND o.auction_date = (value->>'auction_date')::date
                          AND o.lot_number = value->>'lot_number'
                          AND o.scraped_at <= %s AND to_jsonb(o) = value
                    """, ("[" + ",".join(rows) + "]", cutoff))
                    count = cur.rowcount
                    conn.commit()
                    if pressure:
                        # Make deleted space reusable without requiring a table rewrite.
                        conn.autocommit = True
                        try:
                            cur.execute("VACUUM public.copart_yard_observations")
                        finally:
                            conn.autocommit = False
                        cur.execute("SELECT pg_database_size(current_database())")
                        remaining = cur.fetchone()[0]
                        conn.commit()
                        if remaining <= capacity * target:
                            logging.info("Database storage reached the configured target")
                            break
                    logging.info("Drive file %s verified, %d of %d rows removed", file_id, count, len(rows))
                    if count == 0:
                        raise RuntimeError("No archived rows removed; check concurrent updates and permissions")
    archive()


dag = retention()