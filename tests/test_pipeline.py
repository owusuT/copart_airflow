import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from datetime import date
from decimal import Decimal
from uuid import uuid4

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))
from copart_pipeline import (collect_yard, confirmed_nc_lots, ensure_schema, parse_page,
                             pickup_state, read_pages, save_yard)


def fixture(name):
    return (ROOT / "tests" / "fixtures" / (name + ".html")).read_text()


class Browser:
    def __init__(self, *pages):
        self.pages = iter(pages)
        self.page_source = next(self.pages)
        self.following = next(self.pages, None)

    def find_elements(self, by, selector):
        return [self] if self.following is not None else []

    def is_enabled(self):
        return True

    def get_attribute(self, name):
        return None

    def click(self):
        self.page_source = self.following
        self.following = next(self.pages, None)


class PipelineTests(unittest.TestCase):
    def test_requires_configured_nc_yard(self):
        for yard_id, location in [(123, "NC - Concord"), (356, "SC - Columbia")]:
            yard = {"yard_id": yard_id, "location": location}
            with self.assertRaises(ValueError):
                collect_yard(yard)
            with self.assertRaises(ValueError):
                save_yard(None, yard, [])

    def test_filters_by_pickup_address(self):
        rows = [parse_page(fixture(name))[0] for name in ("concord", "raleigh-1", "raleigh-2")]
        sale = "<p>Sale location: NC - Raleigh</p>"
        label = "<strong>After sale pick up location:</strong>"
        pages = {rows[0][7]: sale + label + "<p>Concord, North Carolina 28025</p>",
                 rows[1][7]: sale + label + "<p>Columbia, SC 29201</p>",
                 rows[2][7]: sale + label + "<p>Unavailable</p><p>Delivery: Raleigh NC 27601</p>"}
        self.assertIsNone(pickup_state(pages[rows[2][7]]))

        class Details:
            def get(self, url):
                self.current_url = url
                self.page_source = pages[url]

        from selenium.webdriver.support.ui import WebDriverWait
        with patch("copart_pipeline.WebDriverWait", lambda driver, timeout: WebDriverWait(driver, 0)):
            self.assertEqual(confirmed_nc_lots(Details(), rows), rows[:1])

    def test_page_values(self):
        row, = parse_page(fixture("concord"))
        self.assertEqual(row[:4], ("000101", "Example sedan", Decimal("2450.75"), 12400))
        self.assertIsNone(parse_page("<table><tbody></tbody></table>"))
        self.assertEqual(parse_page("<table><tbody><tr><td>No lots found</td></tr></tbody></table>"), [])
        with self.assertRaises(ValueError):
            parse_page(fixture("concord").replace("$2,450.75", "$12,34"))

    @unittest.skipUnless(os.environ.get("COPART_TEST_DSN"), "requires disposable PostgreSQL")
    def test_two_yards_and_retry(self):
        conn = psycopg2.connect(os.environ["COPART_TEST_DSN"])
        self.addCleanup(conn.close)
        schema = "copart_test_" + uuid4().hex
        with conn, conn.cursor() as cur:
            cur.execute("CREATE SCHEMA " + schema)
            cur.execute("SET search_path TO " + schema)

        def cleanup():
            conn.rollback()
            with conn, conn.cursor() as cur:
                cur.execute("DROP SCHEMA " + schema + " CASCADE")
        self.addCleanup(cleanup)
        ensure_schema(conn)
        concord = dict(yard_id=356, location="NC - Concord", auction_date="2026-03-17")
        raleigh = dict(yard_id=54, location="NC - Raleigh", auction_date="2026-03-17")
        def run(yard, *pages):
            return save_yard(conn, yard, read_pages(Browser(*pages)))

        committed = run(concord, fixture("concord"))
        page1, page2 = fixture("raleigh-1"), fixture("raleigh-2")
        with self.assertRaises(ValueError):
            run(raleigh, page1, page2.replace("000212", "missing"))
        with conn, conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM copart_yard_observations")
            self.assertEqual(cur.fetchone()[0], 1)
        committed += run(raleigh, page1, page2)
        self.assertEqual(run(raleigh, page1, page2.replace("$0.00", "$1.50")), 2)
        with conn, conn.cursor() as cur:
            cur.execute("""SELECT lot_number, auction_date, current_bid, odometer_miles,
                                  scraped_at, pg_typeof(current_bid)::text,
                                  pg_typeof(odometer_miles)::text
                           FROM copart_yard_observations ORDER BY lot_number""")
            rows = cur.fetchall()
        self.assertEqual(len(rows), committed)
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0][:4], ("000101", date(2026, 3, 17), Decimal("2450.75"), 12400))
        self.assertIsNotNone(rows[0][4].tzinfo)
        self.assertEqual(rows[0][5:], ("numeric", "bigint"))
        self.assertEqual(rows[1][2:4], (None, None))
        self.assertEqual(rows[2][2:4], (Decimal("1.50"), 0))

    @unittest.skipUnless(os.environ.get("COPART_TEST_DSN"), "requires disposable PostgreSQL")
    def test_psycopg3_batch_commit_and_rollback(self):
        try:
            import psycopg
        except ImportError:
            self.skipTest("requires psycopg 3")
        dsn = os.environ["COPART_TEST_DSN"]
        schema = "copart_test_" + uuid4().hex
        yard = dict(yard_id=356, location="NC - Concord", auction_date="2026-03-17")
        row, = parse_page(fixture("concord"))
        with psycopg.connect(dsn, autocommit=True) as observer:
            observer.execute("CREATE SCHEMA " + schema)
            try:
                observer.execute("SET search_path TO " + schema)
                options = "-csearch_path=" + schema
                with psycopg.connect(dsn, options=options) as setup:
                    ensure_schema(setup)
                with psycopg.connect(dsn, options=options) as writer:
                    self.assertEqual(save_yard(writer, yard, [row]), 1)
                    updated = (*row[:2], Decimal("9.75"), *row[3:])
                    self.assertEqual(save_yard(writer, yard, [updated]), 1)
                    with self.assertRaises(psycopg.IntegrityError):
                        save_yard(writer, yard, [row, ("invalid", *row[1:])])
                    self.assertEqual(save_yard(writer, yard, []), 0)
                    bids = observer.execute("SELECT current_bid FROM copart_yard_observations")
                    self.assertEqual(bids.fetchall(), [(Decimal("9.75"),)])
            finally:
                observer.execute("DROP SCHEMA " + schema + " CASCADE")
