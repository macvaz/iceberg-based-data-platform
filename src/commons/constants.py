"""Shared project and dataset configuration."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
DATASETS_DIR = PROJECT_ROOT / "datasets"

DATASET_NAME = "aggregated_risk"
INDEX_COLUMN = "holder_id"
INDEX_VALUE = "holder_id_00000"
INDEX_COLUMNS = ["holder_id", "data_date"]

COLUMN_VALUE_FORMATS: dict[str, str] = {}

PARQUET_LOCATION = "s3://lakehouse/staging/parquet/aggregated_risk.parquet"


def get_parquet_dataset_path(dataset_name: str) -> Path:
    """Return the Parquet path for a dataset name."""
    return DATASETS_DIR / f"{dataset_name}.parquet"


def get_lance_dataset_path(dataset_name: str) -> Path:
    """Return the Lance path for a dataset name."""
    return DATASETS_DIR / f"{dataset_name}.lance"
