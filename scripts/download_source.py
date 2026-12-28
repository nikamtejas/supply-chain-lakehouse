"""Download the public SCMS shipment dataset and upload it to the ADLS landing zone.

Usage:
    python scripts/download_source.py --out data/raw/
    python scripts/download_source.py --upload   # needs `az login` and the azure-storage-file-datalake package
"""
from __future__ import annotations

import argparse
import os
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

# "Supply Chain Shipment Pricing Data" - USAID, listed on catalog.data.gov
SOURCE_URL = os.getenv(
    "SC_SOURCE_URL",
    "https://data.usaid.gov/api/views/a3rc-nmf6/rows.csv?accessType=DOWNLOAD",
)


def download(out_dir: Path) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    target = out_dir / f"scms_shipments_{stamp}.csv"
    urllib.request.urlretrieve(SOURCE_URL, target)
    print(f"downloaded {target} ({target.stat().st_size / 1024:.0f} KB)")
    return target


def upload(local_file: Path, account: str, container: str, landing: str) -> None:
    from azure.identity import DefaultAzureCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    service = DataLakeServiceClient(
        account_url=f"https://{account}.dfs.core.windows.net",
        credential=DefaultAzureCredential(),
    )
    fs = service.get_file_system_client(container)
    file_client = fs.get_file_client(f"{landing}/{local_file.name}")
    with local_file.open("rb") as fh:
        file_client.upload_data(fh, overwrite=True)
    print(f"uploaded to abfss://{container}@{account}.dfs.core.windows.net/{landing}/{local_file.name}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="data/raw")
    parser.add_argument("--upload", action="store_true")
    parser.add_argument("--account", default=os.getenv("SC_STORAGE_ACCOUNT", "sclakehousedev"))
    parser.add_argument("--container", default=os.getenv("SC_CONTAINER", "lakehouse"))
    parser.add_argument("--landing", default="landing/shipments")
    args = parser.parse_args()

    local_file = download(Path(args.out))
    if args.upload:
        upload(local_file, args.account, args.container, args.landing)


if __name__ == "__main__":
    main()
