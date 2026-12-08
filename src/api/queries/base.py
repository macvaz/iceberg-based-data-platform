"""Shared query arguments and value parsing."""

import argparse
import ipaddress
from datetime import date, datetime
from typing import TYPE_CHECKING

import pyarrow as pa

from commons.datamodel.aggregated_risk.table import AGGREGATED_RISK_TABLE
from commons.env import get_s3_storage_options, load_env_file, required_env

if TYPE_CHECKING:
    from commons.iceberg import IcebergCatalog


class QueryBase:
    """Common command-line parsing and result formatting."""

    def build_parser(self) -> argparse.ArgumentParser:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument(
            "--iceberg",
            nargs="?",
            const=AGGREGATED_RISK_TABLE.name,
            metavar="DATASET",
        )
        parser.add_argument(
            "--parquet",
            nargs="?",
            const=AGGREGATED_RISK_TABLE.name,
            metavar="DATASET",
        )
        parser.add_argument(
            "--namespace", default="curated", help="Iceberg catalog namespace"
        )
        parser.add_argument(
            "--indexes",
            default=AGGREGATED_RISK_TABLE.partition_columns[0]
            if AGGREGATED_RISK_TABLE.partition_columns
            else "",
            help="comma-separated condition columns",
        )
        parser.add_argument(
            "--values",
            default="202603",
            metavar="VALUES",
        )
        parser.add_argument(
            "--fields", default="*", help="comma-separated result fields or '*'"
        )
        return parser

    def parse_indexes(self, raw_value: str) -> list[str]:
        indexes = [index.strip() for index in raw_value.split(",") if index.strip()]
        if not indexes:
            raise SystemExit("--indexes must contain at least one column name")
        if len(indexes) != len(set(indexes)):
            raise SystemExit("--indexes must not contain duplicate column names")
        return indexes

    def parse_uint64(self, raw_value: str, column: str) -> int:
        try:
            value = int(raw_value)
        except ValueError as error:
            raise SystemExit(
                f"Invalid {column} '{raw_value}'. Use an integer value."
            ) from error
        if -(1 << 63) <= value < (1 << 63):
            return value
        if 0 <= value < (1 << 64):
            return value - (1 << 64)
        raise SystemExit(f"Invalid {column} '{raw_value}'. Expected a 64-bit integer.")

    def parse_ipv4(self, raw_value: str) -> int:
        try:
            unsigned = int(ipaddress.IPv4Address(raw_value))
        except ipaddress.AddressValueError as error:
            raise SystemExit(f"Invalid IPv4 address '{raw_value}'.") from error
        return unsigned - (1 << 32) if unsigned >= (1 << 31) else unsigned

    def parse_value(self, raw_value: str) -> object:
        lowered = raw_value.lower()
        if lowered in {"true", "false"}:
            return lowered == "true"
        try:
            return int(raw_value)
        except ValueError:
            try:
                return float(raw_value)
            except ValueError:
                return raw_value

    def parse_column_values(
        self, indexes: list[str], raw_values: str
    ) -> dict[str, object]:
        raw_values_list = [
            value.strip() for value in raw_values.split(",") if value.strip()
        ]
        if len(indexes) != len(raw_values_list):
            raise SystemExit(
                "--indexes and --values must contain the same number of items"
            )

        column_values: dict[str, object] = {}
        for index, raw_value in zip(indexes, raw_values_list, strict=True):
            if not raw_value:
                raise SystemExit(f"The value for '{index}' must not be empty")
            column_values[index] = self.parse_column_value(index, raw_value)
        return column_values

    def parse_fields(self, raw_value: str) -> list[str] | None:
        if raw_value.strip() == "*":
            return None
        fields = [field.strip() for field in raw_value.split(",") if field.strip()]
        if not fields:
            raise SystemExit("--fields must contain at least one field or '*'")
        return fields

    def format_bytes(self, size_bytes: float) -> str:
        size = float(size_bytes)
        for unit in ("B", "KB", "MB", "GB", "TB"):
            if size < 1000 or unit == "TB":
                return f"{size:.2f} {unit}" if unit != "B" else f"{size:.0f} {unit}"
            size /= 1000
        return f"{size:.2f} TB"

    def parse_column_value(self, column: str, raw_value: str) -> object:
        """Convert one human-readable value for Iceberg and Parquet queries."""
        column_definition = next(
            (
                candidate
                for candidate in AGGREGATED_RISK_TABLE.columns
                if candidate.name == column
            ),
            None,
        )
        if column_definition is not None and pa.types.is_timestamp(
            column_definition.dtype
        ):
            try:
                return datetime.fromisoformat(raw_value)
            except ValueError as error:
                raise SystemExit(
                    f"Invalid {column} '{raw_value}'. Use YYYY-MM-DDTHH:MM format."
                ) from error
        if column_definition is not None and pa.types.is_date(column_definition.dtype):
            try:
                event_date = date.fromisoformat(raw_value)
            except ValueError as error:
                raise SystemExit(
                    f"Invalid {column} '{raw_value}'. Use YYYY-MM-DD format."
                ) from error
            return event_date
        return self.parse_value(raw_value)

    def load_env_file(self) -> None:
        load_env_file()

    def required_env(self, name: str) -> str:
        return required_env(name)

    def get_s3_storage_options(self) -> dict[str, str]:
        return get_s3_storage_options()

    def get_catalog(self, namespace: str = "curated") -> "IcebergCatalog":
        from commons.iceberg import IcebergCatalog

        return IcebergCatalog(namespace)
