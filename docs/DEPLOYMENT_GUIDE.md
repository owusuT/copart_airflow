# Deployment Guide: Copart Airflow ETL Pipeline

This guide provides step-by-step instructions for deploying the Copart scraping pipeline in various environments.

## 🏗️ Environment Setup

### Prerequisites
- Docker & Docker Compose installed
- Git for version control
- Python 3.8+ (for local development)
- PostgreSQL client tools (optional)

### System Requirements
- **RAM**: Minimum 4GB, Recommended 8GB+
- **Storage**: Minimum 10GB free space
- **Network**: Stable internet connection for scraping

## 📦 Installation Steps

### 1. Clone Repository
```bash
git clone <repository-url>
cd copart_airflow
```

### 2. Environment Configuration

#### Option A: Docker Compose (Recommended)
```bash
# Start PostgreSQL
docker-compose up -d

# Verify PostgreSQL is running
docker-compose ps
```

#### Option B: Existing PostgreSQL
Update `airflow_settings.yaml` with your PostgreSQL connection details:
```yaml
connections:
  - conn_id: postgres_default
    conn_type: postgres
    host: your-postgres-host
    port: your-postgres-port
    schema: your-database
    login: your-username
    password: your-password
```

### 3. Airflow Setup

#### Option A: Existing Airflow Installation
```bash
# Install dependencies
pip install -r requirements.txt

# Copy DAG to Airflow
cp dags/ETlcopart.py $AIRFLOW_HOME/dags/

# Restart Airflow services
airflow webserver -D
airflow scheduler -D
```

#### Option B: Docker Airflow
```bash
# Using official Airflow Docker image
docker pull apache/airflow:2.7.2

# Run Airflow with PostgreSQL
docker run -d \
  --name airflow-webserver \
  -p 8081:8080 \
  -e AIRFLOW__CORE__SQL_ALCHEMY_CONN=postgresql://postgres:postgres@host.docker.internal:5435/postgres \
  -e AIRFLOW__CORE__EXECUTOR=LocalExecutor \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -v $(pwd)/dags:/opt/airflow/dags \
  apache/airflow:2.7.2 webserver

docker run -d \
  --name airflow-scheduler \
  -e AIRFLOW__CORE__SQL_ALCHEMY_CONN=postgresql://postgres:postgres@host.docker.internal:5435/postgres \
  -e AIRFLOW__CORE__EXECUTOR=LocalExecutor \
  -v $(pwd)/dags:/opt/airflow/dags \
  apache/airflow:2.7.2 scheduler
```

### 4. Database Initialization
```bash
# Initialize Airflow database (if using new setup)
airflow db init

# Create admin user
airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com \
  --password admin123
```

## 🔧 Configuration

### 1. Airflow Connections
Access Airflow UI at `http://localhost:8081`:

1. Navigate to **Admin → Connections**
2. Add/Update `postgres_default` connection:
   - **Connection Type**: Postgres
   - **Host**: localhost (or your host)
   - **Port**: 5435
   - **Schema**: postgres
   - **Login**: postgres
   - **Password**: postgres
   - **Port**: 5435

### 2. DAG Configuration
Edit `dags/ETlcopart.py` to customize:
- Target locations in `TARGET_LOCATIONS`
- Schedule frequency in `dag` definition
- Retry policies in `default_args`

### 3. Environment Variables (Optional)
```bash
# For Docker deployments
export AIRFLOW__CORE__SQL_ALCHEMY_CONN=postgresql://postgres:postgres@localhost:5435/postgres
export AIRFLOW__WEBSERVER__WEB_SERVER_PORT=8081
```

## 🚀 First Run

### 1. Verify Setup
```bash
# Check DAG is loaded
airflow dags list

# Check for import errors
airflow dags list-import-errors
```

### 2. Access Airflow UI
- **URL**: `http://localhost:8081`
- **Username**: admin
- **Password**: admin123

### 3. Enable DAG
1. Find `copart_scraping_pipeline` in the DAGs list
2. Toggle the switch to **enable** it
3. Verify all tasks are visible in the graph view

### 4. Manual Test Run
1. Click on the DAG name
2. Click **"Trigger DAG"** button
3. Monitor execution in **Grid View**
4. Check task logs for progress

## 📊 Monitoring & Maintenance

### 1. Monitoring Dashboard
Access Airflow UI to monitor:
- DAG execution status
- Task duration trends
- Success/failure rates
- Resource utilization

### 2. Log Management
```bash
# View Airflow logs
airflow logs list --dag-id copart_scraping_pipeline

# View specific task logs
airflow logs show --dag-id copart_scraping_pipeline --task-id scrape_all_locations_task
```

### 3. Database Maintenance
```bash
# Connect to PostgreSQL
docker exec -it copart_airflow_postgres_1 psql -U postgres -d postgres

# Check table size
SELECT schemaname,tablename,attname,n_distinct,correlation FROM pg_stats WHERE tablename='copart_vehicles';

# Clean old data (optional)
DELETE FROM copart_vehicles WHERE scraped_at < NOW() - INTERVAL '30 days';
```

## 🔒 Security Considerations

### 1. Credentials Management
- Use Airflow Variables for sensitive data
- Store passwords in encrypted connections
- Never commit credentials to version control

### 2. Network Security
- Run scraping in isolated network
- Use VPN if required by target website
- Monitor for IP blocking

### 3. Data Protection
- Implement data retention policies
- Consider encryption for sensitive fields
- Regular database backups

## 🐛 Troubleshooting

### Common Issues & Solutions

#### 1. DAG Not Loading
```bash
# Check import errors
airflow dags list-import-errors

# Verify file permissions
ls -la $AIRFLOW_HOME/dags/ETlcopart.py

# Check Python syntax
python -m py_compile dags/ETlcopart.py
```

#### 2. Selenium Issues
```bash
# Check ChromeDriver version
google-chrome --version
chromedriver --version

# Install/update ChromeDriver
pip install --upgrade selenium
```

#### 3. PostgreSQL Connection Issues
```bash
# Test connection
psql -h localhost -p 5435 -U postgres -d postgres

# Check if container is running
docker-compose ps
```

#### 4. Memory Issues
```bash
# Check system resources
docker stats

# Increase Docker memory limits
# In Docker Desktop: Settings → Resources → Memory
```

## 📈 Performance Optimization

### 1. Scraping Optimization
- Adjust `WebDriverWait` timeouts
- Implement request delays
- Use connection pooling
- Cache static data

### 2. Database Optimization
```sql
-- Add indexes for better performance
CREATE INDEX idx_copart_vehicles_location ON copart_vehicles(location);
CREATE INDEX idx_copart_vehicles_scraped_at ON copart_vehicles(scraped_at);

-- Analyze table statistics
ANALYZE copart_vehicles;
```

### 3. Airflow Optimization
- Adjust `parallelism` and `dag_concurrency`
- Use appropriate `max_active_runs_per_dag`
- Monitor scheduler performance

## 🔄 Scaling Up

### 1. Multiple Locations
Add more locations to `TARGET_LOCATIONS`:
```python
TARGET_LOCATIONS = [
    "NC - China Grove",
    "NC - Gastonia", 
    # Add more states/locations
    "SC - Greenville",
    "VA - Richmond"
]
```

### 2. Parallel Processing
```python
# Use dynamic task mapping for parallel scraping
@task
def scrape_location_vehicles(location_info: Dict):
    # Existing scraping logic
    
# In main DAG:
scrape_tasks = scrape_location_vehicles.expand(location_info=locations_task.output)
```

### 3. Distributed Deployment
```yaml
# docker-compose.prod.yml
version: '3.8'
services:
  airflow-webserver:
    image: apache/airflow:2.7.2
    environment:
      - AIRFLOW__CORE__EXECUTOR=CeleryExecutor
      - AIRFLOW__CELERY__BROKER_URL=redis://redis:6379/0
    
  airflow-scheduler:
    image: apache/airflow:2.7.2
    environment:
      - AIRFLOW__CORE__EXECUTOR=CeleryExecutor
      
  airflow-worker:
    image: apache/airflow:2.7.2
    environment:
      - AIRFLOW__CORE__EXECUTOR=CeleryExecutor
    depends_on:
      - redis
      
  redis:
    image: redis:7-alpine
```

## 📝 Backup & Recovery

### 1. Database Backup
```bash
# Create backup
docker exec copart_airflow_postgres_1 pg_dump -U postgres postgres > backup_$(date +%Y%m%d).sql

# Restore backup
docker exec -i copart_airflow_postgres_1 psql -U postgres postgres < backup_20260317.sql
```

### 2. DAG Backup
```bash
# Backup DAG files
tar -czf dags_backup_$(date +%Y%m%d).tar.gz dags/

# Restore DAG files
tar -xzf dags_backup_20260317.tar.gz
```

## 🎯 Production Checklist

### Pre-Deployment
- [ ] All dependencies installed
- [ ] Database connections tested
- [ ] DAG loads without errors
- [ ] Test run completed successfully
- [ ] Monitoring configured
- [ ] Backup procedures documented

### Post-Deployment
- [ ] Monitor first scheduled execution
- [ ] Check data quality
- [ ] Verify error handling
- [ ] Update documentation
- [ ] Train operations team

---

**Support**: For issues, check the [DEBUGGING_JOURNEY.md](DEBUGGING_JOURNEY.md) for detailed troubleshooting steps.
