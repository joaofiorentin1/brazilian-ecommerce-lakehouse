"""
Script to download the Olist dataset from Kaggle.
Requires: pip install kaggle
Set KAGGLE_USERNAME and KAGGLE_KEY environment variables.
"""
import os
import zipfile
from pathlib import Path

DATA_DIR = Path(__file__).parent.parent / "data" / "olist"


def download_olist_dataset() -> None:
    try:
        import kaggle
    except ImportError:
        print("Install kaggle: pip install kaggle")
        raise

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    print("Downloading Olist dataset from Kaggle...")
    kaggle.api.dataset_download_files(
        "olistbr/brazilian-ecommerce",
        path=str(DATA_DIR),
        unzip=True,
    )
    print(f"Dataset downloaded to: {DATA_DIR}")
    files = list(DATA_DIR.glob("*.csv"))
    print(f"Files available ({len(files)}):")
    for f in sorted(files):
        size_mb = f.stat().st_size / 1024 / 1024
        print(f"  {f.name}: {size_mb:.2f} MB")


if __name__ == "__main__":
    if not os.getenv("KAGGLE_USERNAME") or not os.getenv("KAGGLE_KEY"):
        print("Set KAGGLE_USERNAME and KAGGLE_KEY environment variables.")
        print("Get your credentials at: https://www.kaggle.com/settings/account")
        exit(1)
    download_olist_dataset()
