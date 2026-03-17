# Copart Airflow ETL Pipeline

A production-ready Apache Airflow DAG for scraping Copart auction data from North Carolina locations and storing in PostgreSQL.

## 🎯 Project Overview

This project transforms a standalone Python web scraper into a robust Airflow ETL pipeline that:
- Scrapes vehicle auction data from 8 NC Copart locations
- Handles pagination automatically
- Stores structured data in PostgreSQL
- Generates summary reports
- Runs daily with manual trigger capability

## 📁 Project Structure

```
copart_airflow/
├── dags/
│   └── ETlcopart.py           # Main Airflow DAG
├── docker-compose.yml          # PostgreSQL service
├── airflow_settings.yaml       # Airflow connections config
├── requirements.txt            # Python dependencies
├── docs/
│   ├── DEBUGGING_JOURNEY.md    # Detailed troubleshooting guide
│   └── DEPLOYMENT_GUIDE.md     # Setup instructions
└── README.md                   # This file
```

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Apache Airflow 2.x
- PostgreSQL
- Python 3.8+

### Installation

1. **Clone Repository**
```bash
git clone <repository-url>
cd copart_airflow
```

2. **Start PostgreSQL**
```bash
docker-compose up -d
```

3. **Install Dependencies**
```bash
pip install -r requirements.txt
```

4. **Deploy DAG to Airflow**
```bash
cp dags/ETlcopart.py $AIRFLOW_HOME/dags/
```

5. **Configure Airflow Connection**
- Access: `http://localhost:8081`
- Add PostgreSQL connection: `postgres_default`
- Host: localhost, Port: 5435, User: postgres, Password: postgres

6. **Enable & Trigger DAG**
- Find `copart_scraping_pipeline` in Airflow UI
- Toggle to enable
- Click "Trigger DAG" for manual execution

## 🏗️ Architecture

### DAG Components
1. **setup_browser()** - Configures headless Chrome with anti-detection
2. **get_auction_calendar_locations()** - Gets active auction locations
3. **scrape_location_vehicles()** - Scrapes vehicles with pagination
4. **load_data_to_postgres()** - Stores data in PostgreSQL
5. **generate_summary_report()** - Creates execution summary

### Data Flow
```
Browser Setup → Get Locations → Scrape Vehicles → Store in DB → Generate Report
```

### Target Locations
- NC - China Grove
- NC - Gastonia  
- NC - Concord
- NC - Raleigh North
- NC - Raleigh
- NC - Mebane
- NC - Mocksville
- NC - Lumberton

## 📊 Database Schema

```sql
CREATE TABLE copart_vehicles (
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
```

## 🔧 Configuration

### Environment Variables
- `AIRFLOW__CORE__SQL_ALCHEMY_CONN`: PostgreSQL connection string
- `AIRFLOW__WEBSERVER__WEB_SERVER_PORT`: 8081 (avoid conflicts)

### DAG Settings
- **Schedule**: Daily (`@daily`)
- **Max Active Runs**: 1
- **Retries**: 3 with 5-minute delay
- **Timeout**: 30 minutes per task

## 🐛 Troubleshooting

See [DEBUGGING_JOURNEY.md](docs/DEBUGGING_JOURNEY.md) for detailed troubleshooting steps and common issues.

## 📈 Monitoring

### Airflow UI Metrics
- DAG execution time
- Task success/failure rates
- Data volume processed
- PostgreSQL connection health

### Logging
- All tasks include detailed logging
- Error handling with retry logic
- Progress indicators for pagination

## 🔄 Maintenance

### Regular Tasks
- Monitor Copart website structure changes
- Update Chrome/ChromeDriver versions
- Review PostgreSQL storage capacity
- Check Airflow scheduler health

### Scaling Considerations
- Add more NC locations to `TARGET_LOCATIONS`
- Implement parallel processing for multiple locations
- Add data validation and quality checks
- Implement incremental loading strategies

## 📝 Development Notes

### Key Challenges Solved
1. **Selenium Anti-Detection**: Custom headers and Chrome options
2. **Pagination Logic**: Robust next-page detection with multiple selectors
3. **Error Handling**: Comprehensive try-catch with cleanup
4. **Data Extraction**: Flexible parsing for varying HTML structures

### Future Enhancements
- Add vehicle image downloads
- Implement price trend analysis
- Add email notifications for failures
- Create dashboard for auction insights

## 📄 License

This project is for educational and demonstration purposes. Please respect Copart's terms of service when scraping.

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

---

**Last Updated**: March 17, 2026
**Version**: 1.0.0
