"""Iceberg table definition for per-holder validation results."""

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import array, int32, string

RESULTADO_VALIDACIONES_TABLE = TableDefinition(
    name="resultado_validaciones",
    description="Validation failures by reporting fproceso and holder.",
    business_key=("fproceso", "codigo_titular"),
    columns=(
        ColumnDefinition(
            "fproceso",
            int32(),
            desc="Reporting fproceso in YYYYMM format.",
            min_value=201001,
            max_value=209912,
        ),
        ColumnDefinition("codigo_titular", string()),
        ColumnDefinition(
            "validaciones_incumplidas",
            array(string()),
            desc="Validation rules violated for this holder and fproceso.",
        ),
    ),
    partition_columns=("fproceso",),
)
