"""Download NYC Yellow Taxi Parquet files from the TLC for the analysis months.

The Dagster Bronze asset calls download_month() for a month whose file is missing.
"""

import logging
import sys
from pathlib import Path

import requests

log = logging.getLogger(__name__)

sys.path.insert(0, str(Path(__file__).resolve().parent))
from pipeline import MONTHS  # noqa: E402  (two Oct-Mar seasons around the January 2025 fee)

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

# data/raw lives two levels up from this file (src/nyc_taxi_lakehouse/ -> project root)
RAW_DIR = Path(__file__).resolve().parents[2] / "data" / "raw"


def download_month(month: str, raw_dir: Path = RAW_DIR) -> None:
    """Download a single month's Yellow Taxi file, skipping if already present.

    Written to a temporary name and renamed when complete, so a cut download never looks like
    a finished file.
    """
    filename = f"yellow_tripdata_{month}.parquet"
    url = f"{BASE_URL}/{filename}"
    raw_dir.mkdir(parents=True, exist_ok=True)
    destination = raw_dir / filename

    if destination.exists():
        log.info(f"[skip] {filename} already downloaded")
        return

    log.info(f"[downloading] {filename} ...")
    response = requests.get(url, stream=True, timeout=120)
    response.raise_for_status()

    partial = destination.with_suffix(".part")
    with open(partial, "wb") as file:
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            file.write(chunk)
    partial.replace(destination)

    size_mb = destination.stat().st_size / (1024 * 1024)
    log.info(f"[done] {filename} ({size_mb:.1f} MB)")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    log.info(f"Saving files to: {RAW_DIR}")
    for month in MONTHS:
        download_month(month)
    log.info("All downloads finished.")


if __name__ == "__main__":
    main()
