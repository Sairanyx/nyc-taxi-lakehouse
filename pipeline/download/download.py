"""
Downloads NYC Yellow Taxi 2025 trip data and the Taxi Zone Lookup CSV
from the TLC website and uploads them to MinIO under taxi/raw/.

This script is meant to be run once before starting the Spark pipeline.
"""

import sys
import os
import logging
import boto3
import requests
from pathlib import Path

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))
from config.settings import MINIO_ENDPOINT_LOCAL as MINIO_ENDPOINT, MINIO_ACCESS, MINIO_SECRET, BUCKET

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)

# Local folder where files are saved before uploading

LOCAL_DATA_DIR = Path("data/raw")

# TLC download URLs

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
YEAR     = "2025"
MONTHS   = [f"{m:02d}" for m in range(1, 13)]


def download_file(url, save_path):
    """Downloads a file from a URL and saves it locally in 8MB chunks."""

    # Skips if already downloaded

    if save_path.exists():
        logger.info(f"[SKIP] {save_path.name} already downloaded")
        return True

    logger.info(f"[DOWNLOAD] {url}")
    response = requests.get(url, stream=True, timeout=60)

    # Stops here on a 403/404 so an error page is never saved as data

    response.raise_for_status()

    # Saves file in chunks to avoid loading it all into memory
    # Uses a temporary name so an interrupted download is not skipped on the next run

    save_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = save_path.with_name(save_path.name + ".part")
    with open(part_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8 * 1024 * 1024):
            f.write(chunk)
    part_path.replace(save_path)

    logger.info(f"[SAVED] {save_path.name}")
    return True


def upload_to_minio(s3, file_path, filename):
    """Uploads a local file to the taxi/raw/ folder in MinIO."""
    s3.upload_file(
        Filename=str(file_path),
        Bucket=BUCKET,
        Key=f"raw/{filename}",
    )
    logger.info(f"[UPLOADED] {filename} to taxi/raw/")


def main():
    """Downloads all 12 months of the trip data and the zone lookup CSV and then uploads to MinIO."""

    # Creates a local staging folder if it doesn't exist already

    LOCAL_DATA_DIR.mkdir(parents=True, exist_ok=True)

    # Connects to MinIO

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
    )
    logger.info(f"Connected to MinIO at {MINIO_ENDPOINT}")

    # Downloads and upload all 12 months of Yellow Taxi data

    logger.info("Downloading Yellow Taxi trip data ...")
    for month in MONTHS:
        filename  = f"yellow_tripdata_{YEAR}-{month}.parquet"
        save_path = LOCAL_DATA_DIR / filename
        if download_file(f"{BASE_URL}/{filename}", save_path):
            upload_to_minio(s3, save_path, filename)

    # Downloads and uploads the Zone Lookup CSV (this is used for borough/zone name joins)

    logger.info("Downloading Taxi Zone Lookup CSV ...")
    zone_path = LOCAL_DATA_DIR / "taxi_zone_lookup.csv"
    if download_file(ZONE_URL, zone_path):
        upload_to_minio(s3, zone_path, "taxi_zone_lookup.csv")

    logger.info("All files uploaded to MinIO at taxi/raw/")


if __name__ == "__main__":
    main()