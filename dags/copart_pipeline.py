import logging
import re
from datetime import date, datetime, timezone
from decimal import Decimal
from urllib.parse import urlencode, urljoin, urlsplit

from bs4 import BeautifulSoup
from selenium import webdriver
from selenium.common.exceptions import TimeoutException
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait

BASE = "https://www.copart.com"
YARDS = {41: "NC - China Grove", 340: "NC - Gastonia", 356: "NC - Concord",
         368: "NC - Raleigh North", 54: "NC - Raleigh", 154: "NC - Mebane",
         196: "NC - Mocksville", 338: "NC - Lumberton"}
NEXT = "a[aria-label='Next'], .pagination-next, .next-page, a[title*='Next'], .p-paginator-next"
EMPTY = {"no records found", "no lots found", "no vehicles found", "no records available"}
QUANTITY = r"(?:\d{1,3}(?:,\d{3})+|\d+)"


def parse_page(html):
    """Return None while loading, [] for a confirmed empty list, or validated lot rows."""
    soup = BeautifulSoup(html, "html.parser")
    for table in soup.select("table"):
        body = table.select("tbody tr")
        if len(body) == 1 and body[0].get_text(" ", strip=True).lower().rstrip(".") in EMPTY:
            return []
        if not table.select_one("a[href*='/lot/'], tr.viewed-lot-row, tr.p-selectable-row"):
            continue
        rows = []
        for tr in body:
            cells = tr.find_all("td", recursive=False)
            if len(cells) < 6:
                raise ValueError("Unexpected vehicle row layout")
            link = cells[1].select_one("a[href]")
            lot = re.search(r"\b\d+\b", link.get_text(" ", strip=True)) if link else None
            if not lot:
                raise ValueError("Vehicle row is missing its lot number")
            title, condition, sale, bids = [cell.get_text(" ", strip=True) for cell in cells[2:6]]
            price = re.search(r"\$\s*(" + QUANTITY + r"(?:\.\d{1,2})?)(?![\d.,])", bids)
            if "$" in bids and not price:
                raise ValueError("Unrecognized bid format")
            miles = re.search(r"(?<![\d.,])(" + QUANTITY + r")\s*miles?\b", condition, re.I)
            vin = re.search(r"\b[A-HJ-NPR-Z0-9]{17}\b", title)
            damage = re.search(r"front end|rear end|side|undercarriage|water|fire|hail", condition, re.I)
            img = cells[0].select_one("img[src]")
            rows.append((lot[0], title or None, Decimal(price[1].replace(",", "")) if price else None,
                         int(miles[1].replace(",", "")) if miles else None, vin[0] if vin else None,
                         damage[0].title() if damage else None, sale or None, urljoin(BASE, link["href"]),
                         urljoin(BASE, img["src"]) if img else None))
        return rows or None
    return None


def read_pages(driver):
    wait = WebDriverWait(driver, 20)

    def ready(browser):
        rows = parse_page(browser.page_source)
        return (rows,) if rows is not None else False

    rows, = wait.until(ready)
    seen = set()
    result = []
    while rows:
        ids = {r[0] for r in rows}
        if len(ids) != len(rows) or ids & seen:
            raise ValueError("Repeated lot on a sale list")
        seen.update(ids)
        result.extend(rows)
        buttons = driver.find_elements(By.CSS_SELECTOR, NEXT)
        if not buttons:
            if driver.find_elements(By.CSS_SELECTOR, ".p-paginator, .pagination"):
                raise ValueError("Paginator present with no recognizable next control")
            break
        button = buttons[0]
        if (not button.is_enabled() or button.get_attribute("aria-disabled") == "true"
                or "disabled" in (button.get_attribute("class") or "").lower()):
            break
        button.click()

        def advanced(browser):
            page = parse_page(browser.page_source)
            return page if page and {row[0] for row in page} != ids else False

        rows = wait.until(advanced)
    return result


def require_nc_yard(yard):
    if yard["yard_id"] not in YARDS or YARDS[yard["yard_id"]] != yard["location"]:
        raise ValueError("Yard must match a configured North Carolina yard")


PICKUP_LABEL = re.compile(r"^(?:after sale )?pick[ -]?up location\s*:?\s*$", re.I)
ADDRESS_STATE = re.compile(r"\b([A-Z]{2}|North Carolina)\s*,?\s+\d{5}(?:-\d{4})?\b", re.I)


def pickup_state(html):
    """Read the address immediately following Copart's pickup-location label."""
    soup = BeautifulSoup(html, "html.parser")
    states = set()
    for label in soup.find_all(string=lambda s: s and PICKUP_LABEL.fullmatch(s.strip())):
        # Keep the address bounded to the label's value. Other panels contain
        # different addresses, such as the selling yard and delivery destination.
        value = label.parent.find_next_sibling()
        if value is None or value.name in {"h1", "h2", "h3", "h4", "h5", "label", "dt"}:
            continue
        address = value.get_text(" ", strip=True)
        if re.search(r"\b(?:location|hours|shipping|delivery)\s*:", address, re.I):
            continue
        for match in ADDRESS_STATE.finditer(address):
            state = match[1].upper()
            states.add("NC" if state == "NORTH CAROLINA" else state)
    return states.pop() if len(states) == 1 else None


def confirmed_nc_lots(driver, rows):
    confirmed = []
    for row in rows:
        lot_number, detail_url = row[0], row[7]
        def is_detail(url):
            parsed = urlsplit(url)
            return (parsed.scheme == "https" and parsed.netloc in {"www.copart.com", "copart.com"}
                    and re.match(rf"^/lot/{re.escape(lot_number)}(?:/|$)", parsed.path))

        if not is_detail(detail_url):
            raise ValueError(f"Unexpected details URL for lot {lot_number}")
        driver.get(detail_url)
        try:
            state = WebDriverWait(driver, 10).until(
                lambda browser: is_detail(browser.current_url) and pickup_state(browser.page_source)
            )
        except TimeoutException:
            logging.warning("Skipping lot %s: pickup state could not be confirmed", lot_number)
            continue
        if state == "NC":
            confirmed.append(row)
        else:
            logging.info("Skipping lot %s: pickup state %s", lot_number, state)
    return confirmed


def collect_yard(yard):
    require_nc_yard(yard)
    query = urlencode({"location": yard["location"], "saleDate": "", "liveAuction": "false",
                       "from": "", "yardNum": yard["yard_id"]})
    options = webdriver.ChromeOptions()
    options.add_argument("--headless")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.binary_location = "/usr/bin/chromium"
    with webdriver.Chrome(service=Service("/usr/bin/chromedriver"), options=options) as driver:
        driver.get(f"{BASE}/saleListResult/{yard['yard_id']}/{yard['auction_date']}?{query}")
        rows = read_pages(driver)
        return confirmed_nc_lots(driver, rows)


def ensure_schema(conn):
    with conn, conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS copart_yard_observations (
                yard_id integer NOT NULL, auction_date date NOT NULL,
                lot_number text NOT NULL CHECK (lot_number ~ '^[0-9]+$'),
                location text NOT NULL, vehicle_title text, current_bid numeric(14,2)
                    CHECK (current_bid >= 0), odometer_miles bigint CHECK (odometer_miles >= 0),
                vin varchar(17), damage text, sale_info_raw text, url text, image_url text,
                scraped_at timestamptz NOT NULL, PRIMARY KEY (yard_id, auction_date, lot_number)
            )
        """)


def save_yard(conn, yard, rows):
    require_nc_yard(yard)
    day = date.fromisoformat(yard["auction_date"])
    observed = datetime.now(timezone.utc)
    values = [(yard["yard_id"], day, yard["location"], *row, observed) for row in rows]
    if not values:
        return 0
    try:
        with conn.cursor() as cur:
            cur.executemany("""
                INSERT INTO copart_yard_observations
                    (yard_id, auction_date, location, lot_number, vehicle_title, current_bid,
                     odometer_miles, vin, damage, sale_info_raw, url, image_url, scraped_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (yard_id, auction_date, lot_number) DO UPDATE SET
                    location = excluded.location, vehicle_title = excluded.vehicle_title,
                    current_bid = excluded.current_bid, odometer_miles = excluded.odometer_miles,
                    vin = excluded.vin, damage = excluded.damage, sale_info_raw = excluded.sale_info_raw,
                    url = excluded.url, image_url = excluded.image_url, scraped_at = excluded.scraped_at
            """, values)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return len(values)
