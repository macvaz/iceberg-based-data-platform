"""Iceberg table definition for per-holder validation results."""

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import array, int32, string

VALIDATION_RESULTS_TABLE = TableDefinition(
    name="validation_results",
    description="Validation failures by reporting month and holder.",
    business_key=("month", "holder_id"),
    columns=(
        ColumnDefinition(
            "month",
            int32(),
            desc="Reporting month in YYYYMM format.",
            min_value=201001,
            max_value=209912,
        ),
        ColumnDefinition("holder_id", string()),
        ColumnDefinition(
            "violated_validations",
            array(string()),
            desc="Validation rules violated for this holder and month.",
        ),
    ),
    partition_columns=("month",),
)
