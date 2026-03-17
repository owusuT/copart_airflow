from airflow import DAG
from airflow.operators.python import PythonOperator 
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from airflow.providers.http.hooks.http import HttpHook
from airflow.models import Variable
import requests
from bs4 import BeautifulSoup
import pandas as pd
import logging 
import time
import re
from datetime import datetime, timedelta
from typing import List, Dict
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.chrome.options import Options
from selenium.common.exceptions import TimeoutException, NoSuchElementException
import json
import csv
import os

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'catchup': False
}

# Connection IDs
Postgres_conn_ID='postgres_default'
API_Conn_ID='copart_api'

# Target NC locations
TARGET_LOCATIONS = [
    "NC - China Grove",
    "NC - Gastonia", 
    "NC - Concord",
    "NC - Raleigh North",
    "NC - Raleigh",
    "NC - Mebane",
    "NC - Mocksville",
    "NC - Lumberton"
]

# Copart base URL
BASE_URL = "https://www.copart.com"

## DAG

dag = DAG(
    'copart_scraping_pipeline',
    default_args=default_args,
    description='Copart auction scraping pipeline with ETL',
    schedule=timedelta(days=1),
    max_active_runs=1,
    tags=['scraping', 'copart', 'daily']
)

@task(dag=dag)
def setup_browser():
    """Setup Selenium WebDriver for scraping"""
    chrome_options = Options()
    chrome_options.add_argument('--headless')
    chrome_options.add_argument('--no-sandbox')
    chrome_options.add_argument('--disable-dev-shm-usage')
    chrome_options.add_argument('--disable-gpu')
    chrome_options.add_argument('--window-size=1920,1080')
    chrome_options.add_argument('--disable-blink-features=AutomationControlled')
    chrome_options.add_experimental_option("excludeSwitches", ["enable-automation"])
    chrome_options.add_experimental_option('useAutomationExtension', False)
    chrome_options.add_argument('--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36')
    
    try:
        driver = webdriver.Chrome(options=chrome_options)
        driver.implicitly_wait(10)
        logging.info("Browser setup successful")
        return True
    except Exception as e:
        logging.error(f"Error setting up browser: {e}")
        raise e

@task(dag=dag)
def get_auction_calendar_locations():
    """Get auction calendar locations with auctions today"""
    locations_found = []
    
    try:
        # Setup driver for this task
        chrome_options = Options()
        chrome_options.add_argument('--headless')
        chrome_options.add_argument('--no-sandbox')
        chrome_options.add_argument('--disable-dev-shm-usage')
        chrome_options.add_argument('--disable-gpu')
        chrome_options.add_argument('--disable-blink-features=AutomationControlled')
        chrome_options.add_experimental_option("excludeSwitches", ["enable-automation"])
        chrome_options.add_experimental_option('useAutomationExtension', False)
        
        driver = webdriver.Chrome(options=chrome_options)
        driver.implicitly_wait(10)
        
        # Go to auction calendar
        calendar_url = f"{BASE_URL}/auctionCalendar"
        logging.info(f"Visiting: {calendar_url}")
        
        driver.get(calendar_url)
        
        # Wait for calendar to load
        WebDriverWait(driver, 20).until(
            EC.presence_of_element_located((By.TAG_NAME, "table"))
        )
        time.sleep(5)
        
        # Get page source
        html = driver.page_source
        soup = BeautifulSoup(html, 'html.parser')
        
        logging.info("Looking for NC locations with auctions scheduled...")
        
        # Use fallback approach with direct URLs for each location
        today = datetime.now().strftime('%Y-%m-%d')
        
        yard_mapping = {
            "NC - China Grove": "41",
            "NC - Gastonia": "340", 
            "NC - Concord": "356",
            "NC - Raleigh North": "368",
            "NC - Raleigh": "54",
            "NC - Mebane": "154",
            "NC - Mocksville": "196",
            "NC - Lumberton": "338"
        }
        
        for target_location in TARGET_LOCATIONS:
            yard_num = yard_mapping.get(target_location)
            if yard_num:
                fallback_url = f"{BASE_URL}/saleListResult/{yard_num}/{today}?location={target_location.replace(' ', '%20')}&saleDate=&liveAuction=false&from=&yardNum={yard_num}"
                
                locations_found.append({
                    'location': target_location,
                    'sale_list_url': fallback_url,
                    'full_text': f"Fallback: {target_location}"
                })
                logging.info(f"✓ Found {target_location}: {fallback_url}")
        
        driver.quit()
        
    except Exception as e:
        logging.error(f"Error getting auction calendar: {e}")
        raise e
    
    logging.info(f"Found {len(locations_found)} NC locations with auctions today")
    return locations_found

@task(dag=dag)
def scrape_location_vehicles(location_info: Dict):
    """Scrape all vehicles from a specific location"""
    location = location_info['location']
    sale_list_url = location_info['sale_list_url']
    
    all_vehicles = []
    page = 1
    
    try:
        # Setup driver
        chrome_options = Options()
        chrome_options.add_argument('--headless')
        chrome_options.add_argument('--no-sandbox')
        chrome_options.add_argument('--disable-dev-shm-usage')
        chrome_options.add_argument('--disable-gpu')
        chrome_options.add_argument('--disable-blink-features=AutomationControlled')
        chrome_options.add_experimental_option("excludeSwitches", ["enable-automation"])
        chrome_options.add_experimental_option('useAutomationExtension', False)
        
        driver = webdriver.Chrome(options=chrome_options)
        driver.implicitly_wait(10)
        
        # Go to the sale list page
        driver.get(sale_list_url)
        
        # Wait for the vehicle table to load
        WebDriverWait(driver, 15).until(
            EC.presence_of_element_located((By.TAG_NAME, "table"))
        )
        time.sleep(3)
        
        has_next_page = True
        while has_next_page:
            logging.info(f"Scraping page {page}...")
            
            # Get current page source
            html = driver.page_source
            vehicles = extract_vehicles_from_page(html, location)
            
            if vehicles:
                all_vehicles.extend(vehicles)
                logging.info(f"  Found {len(vehicles)} vehicles on page {page}")
            else:
                logging.info(f"  No vehicles found on page {page}")
            
            # Try to find and click next page
            try:
                next_selectors = [
                    "a[aria-label='Next']",
                    ".pagination-next",
                    ".next-page",
                    "a[title*='Next']",
                    ".p-paginator-next",
                    "a.ng-star-inserted[aria-label='Next']"
                ]
                
                next_button = None
                for selector in next_selectors:
                    try:
                        next_button = driver.find_element(By.CSS_SELECTOR, selector)
                        break
                    except NoSuchElementException:
                        continue
                
                if not next_button:
                    logging.info("  No next button found - this is last page")
                    has_next_page = False
                    continue
                
                # Check if next button is disabled
                next_button_classes = next_button.get_attribute('class') or ''
                next_button_aria = next_button.get_attribute('aria-disabled') or ''
                
                if ('disabled' in next_button_classes.lower() or 
                    next_button_aria == 'true' or
                    'p-disabled' in next_button_classes.lower()):
                    logging.info("  Next button is disabled - reached last page")
                    has_next_page = False
                    continue
                
                # Click next page
                logging.info("  Clicking next page...")
                driver.execute_script("arguments[0].click();", next_button)
                
                time.sleep(3)
                WebDriverWait(driver, 10).until(
                    EC.presence_of_element_located((By.TAG_NAME, "table"))
                )
                time.sleep(2)
                page += 1
                
            except NoSuchElementException:
                logging.info("  No pagination found - this is only page")
                has_next_page = False
            except Exception as e:
                logging.error(f"  Error with pagination: {e}")
                has_next_page = False
        
        driver.quit()
        
    except Exception as e:
        logging.error(f"Error scraping {location}: {e}")
        raise e
    
    logging.info(f"Total vehicles from {location}: {len(all_vehicles)}")
    return all_vehicles

def extract_vehicles_from_page(html: str, location: str) -> List[Dict]:
    """Extract vehicle data from page HTML"""
    vehicles = []
    soup = BeautifulSoup(html, 'html.parser')
    
    # Find all vehicle rows in the table
    possible_selectors = [
        'tr.p-element.p-selectable-row.ng-star-inserted',
        'tr.viewed-lot-row',
        'tbody tr.ng-star-inserted',
        'table tbody tr'
    ]
    
    listings = []
    for selector in possible_selectors:
        listings = soup.select(selector)
        if listings:
            logging.info(f"  Using selector: {selector}")
            break
    
    for listing in listings:
        vehicle = parse_vehicle_row(listing, location)
        if vehicle and vehicle.get('lot_number'):
            vehicles.append(vehicle)
    
    return vehicles

def parse_vehicle_row(row_element, location: str) -> Dict:
    """Parse vehicle data from a table row"""
    vehicle = {
        'lot_number': '',
        'vehicle_title': '',
        'current_bid': '',
        'location': location,
        'sale_date': '',
        'sale_time': '',
        'vin': '',
        'odometer': '',
        'damage': '',
        'engine': '',
        'transmission': '',
        'body_style': '',
        'color': '',
        'keys': '',
        'url': '',
        'image_url': '',
        'scraped_at': datetime.now().isoformat()
    }
    
    try:
        cells = row_element.find_all(['td', 'th'])
        
        if len(cells) >= 6:
            # Column 0: Image
            img_elem = cells[0].find('img')
            if img_elem and img_elem.get('src'):
                vehicle['image_url'] = img_elem['src']
            
            # Column 1: Lot info
            lot_link = cells[1].find('a', href=True)
            if lot_link:
                href = lot_link['href']
                if not href.startswith('http'):
                    if href.startswith('/'):
                        href = BASE_URL + href
                    else:
                        href = f"{BASE_URL}/{href}"
                vehicle['url'] = href
                
                lot_text = lot_link.get_text(strip=True)
                lot_match = re.search(r'(\d+)', lot_text)
                if lot_match:
                    vehicle['lot_number'] = lot_match.group(1)
            
            # Column 2: Vehicle info
            vehicle_info = cells[2].get_text(strip=True)
            if vehicle_info:
                vehicle['vehicle_title'] = vehicle_info
                vin_match = re.search(r'(\b[A-HJ-NPR-Z0-9]{17}\b)', vehicle_info)
                if vin_match:
                    vehicle['vin'] = vin_match.group(1)
            
            # Column 3: Condition
            condition_info = cells[3].get_text(strip=True)
            if condition_info:
                damage_keywords = ['front end', 'rear end', 'side', 'undercarriage', 'water', 'fire', 'hail']
                for keyword in damage_keywords:
                    if keyword in condition_info.lower():
                        vehicle['damage'] = keyword.title()
                        break
                
                odo_match = re.search(r'(\d+[\d,]*\s*miles?)', condition_info.lower())
                if odo_match:
                    vehicle['odometer'] = odo_match.group(1)
            
            # Column 4: Sale info
            sale_info = cells[4].get_text(strip=True)
            if sale_info:
                vehicle['sale_date'] = sale_info
            
            # Column 5: Bids
            if len(cells) > 5:
                bid_info = cells[5].get_text(strip=True)
                if bid_info:
                    bid_match = re.search(r'\$[\d,]+', bid_info)
                    if bid_match:
                        vehicle['current_bid'] = bid_match.group(0)
                        
    except Exception as e:
        logging.error(f"Error parsing vehicle row: {e}")
    
    return vehicle

@task(dag=dag)
def load_data_to_postgres(all_vehicles: List[Dict]):
    """Load scraped vehicle data to PostgreSQL"""
    if not all_vehicles:
        logging.info("No vehicles to load")
        return
    
    try:
        pg_hook = PostgresHook(postgres_conn_id=Postgres_conn_ID)
        
        # Create table if not exists
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS copart_vehicles (
            lot_number VARCHAR(50),
            vehicle_title TEXT,
            current_bid VARCHAR(50),
            location VARCHAR(100),
            sale_date TEXT,
            sale_time TEXT,
            vin VARCHAR(20),
            odometer VARCHAR(50),
            damage VARCHAR(100),
            engine VARCHAR(100),
            transmission VARCHAR(100),
            body_style VARCHAR(100),
            color VARCHAR(100),
            keys VARCHAR(50),
            url TEXT,
            image_url TEXT,
            scraped_at TIMESTAMP,
            PRIMARY KEY (lot_number, scraped_at)
        );
        """
        
        pg_hook.run(create_table_sql)
        
        # Prepare data for insertion
        rows_to_insert = []
        for vehicle in all_vehicles:
            rows_to_insert.append([
                vehicle.get('lot_number', ''),
                vehicle.get('vehicle_title', ''),
                vehicle.get('current_bid', ''),
                vehicle.get('location', ''),
                vehicle.get('sale_date', ''),
                vehicle.get('sale_time', ''),
                vehicle.get('vin', ''),
                vehicle.get('odometer', ''),
                vehicle.get('damage', ''),
                vehicle.get('engine', ''),
                vehicle.get('transmission', ''),
                vehicle.get('body_style', ''),
                vehicle.get('color', ''),
                vehicle.get('keys', ''),
                vehicle.get('url', ''),
                vehicle.get('image_url', ''),
                vehicle.get('scraped_at', datetime.now())
            ])
        
        # Insert data
        insert_sql = """
        INSERT INTO copart_vehicles (
            lot_number, vehicle_title, current_bid, location, sale_date, sale_time,
            vin, odometer, damage, engine, transmission, body_style, color, keys,
            url, image_url, scraped_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (lot_number, scraped_at) DO NOTHING
        """
        
        pg_hook.insert_rows(table='copart_vehicles', rows=rows_to_insert, target_fields=[
            'lot_number', 'vehicle_title', 'current_bid', 'location', 'sale_date', 'sale_time',
            'vin', 'odometer', 'damage', 'engine', 'transmission', 'body_style', 'color', 'keys',
            'url', 'image_url', 'scraped_at'
        ])
        
        logging.info(f"Successfully loaded {len(rows_to_insert)} vehicles to PostgreSQL")
        
    except Exception as e:
        logging.error(f"Error loading data to PostgreSQL: {e}")
        raise e

@task(dag=dag)
def generate_summary_report(all_vehicles: List[Dict]):
    """Generate summary report of scraped data"""
    if not all_vehicles:
        logging.info("No vehicles to summarize")
        return
    
    # Location breakdown
    location_counts = {}
    for v in all_vehicles:
        loc = v.get('location', 'Unknown')
        location_counts[loc] = location_counts.get(loc, 0) + 1
    
    logging.info(f"Total vehicles scraped: {len(all_vehicles)}")
    logging.info("Vehicles by location:")
    for loc, count in sorted(location_counts.items()):
        logging.info(f"  {loc}: {count}")
    # Sample vehicle data
    if all_vehicles:
        logging.info("Sample vehicle data:")
        sample = all_vehicles[0]
        for key, value in sample.items():
            if value:
                logging.info(f"  {key}: {value}")

@task(dag=dag)
def scrape_all_locations_task():
    """Scrape all locations and return combined results - FIXED to call functions properly"""
    locations = get_auction_calendar_locations()
    all_vehicles = []
    
    for location_info in locations:
        vehicles = scrape_location_vehicles(location_info)
        if vehicles:
            all_vehicles.extend(vehicles)
    
    logging.info(f"Total vehicles scraped from all locations: {len(all_vehicles)}")
    return all_vehicles

# Define the task flow
setup_browser_task = setup_browser()
locations_task = get_auction_calendar_locations()
scrape_task = scrape_all_locations_task()

# Set task dependencies
setup_browser_task >> locations_task
locations_task >> scrape_task