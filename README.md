# Copart auction observations

The daily Airflow DAG checks eight North Carolina yards at 6 a.m. Eastern. Each yard runs and retries independently, with up to two browsers active. A yard commits only after pagination finishes. The final report counts the observations written by each yard.

## Website scraping

Use [Scrapling](https://github.com/D4Vinci/Scrapling) for new website scraping work. The current DAG uses Selenium and Beautiful Soup. When introducing Scrapling into the DAG, add the tested version to `requirements.txt` so the Airflow container installs it. Verify that the scraper still follows pagination and checks each lot's pickup location.

## North Carolina lots

Only the eight configured North Carolina yards are requested. Before writing a
lot, the scraper checks its Copart detail page for a pickup address in North
Carolina. An out-of-state or unconfirmed pickup address is skipped and logged.
This also applies to offsite lots sold through a North Carolina yard. The
filter applies to new scrapes. Previously stored observations have no recorded
pickup-state verification.

## Local deployment

Run `docker compose up --build -d` and open [Airflow](http://localhost:8081). Use `docker compose logs airflow` for the standalone login details. Enable `copart_scraping_pipeline`. For manual runs, set the optional `auction_date` parameter (YYYY-MM-DD) to the intended sale day. Scheduled runs use the local date at the end of the scheduling interval.

## PostgreSQL data

Compose provisions Airflow metadata in the `airflow` database. Auction observations go to `postgres.public.copart_yard_observations`. Existing `copart_vehicles` history remains accessible separately. Its free-text sale information and timezone-free timestamps are insufficient to infer a reliable auction date for every old row.

| Field | PostgreSQL type | Meaning |
| --- | --- | --- |
| yard_id, auction_date, lot_number | integer, date, text | Daily observation key. Lot identifiers preserve leading zeroes. |
| current_bid | numeric(14,2) | Dollar amount with cents |
| odometer_miles | bigint | Whole reported miles |
| vin | varchar(17) | Full VIN when present |
| scraped_at | timestamptz | Time the completed scrape was prepared for storage |
| sale_info_raw | text | Source sale description retained verbatim as visible text |
| location, vehicle_title, damage, url, image_url | text | Yard and listing details |

Missing optional values use SQL NULL. A retry updates matching observations. Earlier lots seen on the same day stay in the table if they subsequently disappear. The report counts rows committed by the current run.

```sql
SELECT auction_date, location, count(*) AS lots, avg(current_bid) AS average_bid
FROM public.copart_yard_observations
GROUP BY auction_date, location
ORDER BY auction_date DESC, location;
```

See the [deployment guide](docs/DEPLOYMENT_GUIDE.md) for validation commands.
