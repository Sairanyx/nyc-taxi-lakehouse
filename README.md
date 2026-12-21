# NYC Taxi Lakehouse

![Python 3.11](https://img.shields.io/badge/python-3.11-F7B731)
![Apache Spark 3.5.1](https://img.shields.io/badge/spark-3.5.1-F7B731)
![Storage: MinIO](https://img.shields.io/badge/storage-MinIO-F7B731)
[![MIT license](https://img.shields.io/badge/license-MIT-F7B731)](LICENSE)
![Built at Turku AMK, 2026](https://img.shields.io/badge/built%20at-Turku%20AMK%2C%202026-F7B731)

A data lakehouse for the 2025 NYC Yellow Taxi trips, 48.7 million rows. Apache Spark cleans and aggregates the data through bronze, silver and gold layers in MinIO. DuckDB reads the gold layer for a FastAPI service and a Streamlit dashboard.

![Streamlit dashboard with monthly averages and ride demand by hour for 2025](docs/dashboard.png)

## Architecture

```mermaid
%%{init: {'theme':'base','themeVariables':{'primaryColor':'#F7B731','primaryTextColor':'#1a1a1a','primaryBorderColor':'#1a1a1a','lineColor':'#b8860b'}}}%%
flowchart LR
  TLC["NYC TLC<br/>Parquet files"] --> RAW["raw"]
  RAW --> BRONZE["bronze"]
  BRONZE --> SILVER["silver"]
  SILVER --> GOLD["gold"]
  GOLD --> DUCK["DuckDB"]
  DUCK --> API["FastAPI"]
  DUCK --> DASH["Streamlit"]
```

| Layer | Contents |
|---|---|
| `raw` | Original TLC Parquet files and the taxi zone lookup, never modified |
| `bronze` | All months combined into one dataset |
| `silver` | Renamed columns, trip duration added, invalid trips, outliers and duplicates removed |
| `gold` | Six aggregated tables, one for each API endpoint |

Silver keeps trips that last from 1 minute to under 2 hours and cover less than 30 miles.

## Getting started

You need Docker with Docker Compose, and Python 3.11 for the download script.

**1. Clone and configure**

```bash
git clone https://github.com/Sairanyx/nyc-taxi-lakehouse.git
cd nyc-taxi-lakehouse
cp environment/.env.example environment/.env
```

Set your own MinIO username and password in `environment/.env`. The password needs at least 8 characters.

**2. Start the services**

```bash
docker compose -f environment/docker-compose.yml up --build -d
```

**3. Download the data and upload it to MinIO**

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install boto3==1.34.69 requests==2.31.0 python-dotenv==1.0.1
python pipeline/download/download.py
```

**4. Run the pipeline**

```bash
docker exec spark-master python3 /opt/pipeline/bronze/ingest.py
docker exec spark-master python3 /opt/pipeline/silver/clean_silver.py
docker exec spark-master python3 /opt/pipeline/gold/build_gold.py
```

**5. Check the results (optional)**

```bash
docker exec spark-master python3 /opt/pipeline/validation/validate_pipeline.py
```

There is also a validation script for each layer in `pipeline/validation/`.

| Service | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| API docs | http://localhost:8000/docs |
| MinIO console | http://localhost:9001 |
| Spark UI | http://localhost:8080 |

## API

| Endpoint | Returns |
|---|---|
| `GET /hourly-demand` | Rides for each hour of the day |
| `GET /demand-by-borough` | Rides for each pickup borough |
| `GET /popular-routes` | Top 20 borough-to-borough routes |
| `GET /avg-duration` | Average trip duration in minutes, by month |
| `GET /avg-distance` | Average trip distance in miles, by month |
| `GET /avg-passengers` | Average passenger count, by month |

The dashboard charts the same six tables.

## Project structure

```
api/           FastAPI service
config/        Shared settings and Spark session
dashboard/     Streamlit dashboard
environment/   Docker Compose, Dockerfiles and .env.example
pipeline/      Download, bronze, silver, gold and validation scripts
```

## Authors

- **Eduard Rednic**, [@Sairanyx](https://github.com/Sairanyx)
- **Zoi Theofilakou**, [@zoitheofilakou-ctrl](https://github.com/zoitheofilakou-ctrl)

Final project for the DEAI Big Data Engineering course at Turku University of Applied Sciences (Turku AMK), 2026. Trip data comes from the [NYC Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

## License

The code is under the [MIT license](LICENSE). The trip data belongs to its source and is not covered by it.

---

Part of my portfolio. More projects and my studies: [journey-to-ai-robotics](https://github.com/Sairanyx/journey-to-ai-robotics)
