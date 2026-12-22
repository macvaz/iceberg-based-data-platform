"""Iceberg table definition for validation results by operation and holder."""

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import array, int32, string

RESULTADO_VALIDACIONES_TABLE = TableDefinition(
    name="resultado_validaciones",
    description="Validation failures by reporting period, operation, and holder.",
    business_key=("fproceso", "entidad", "codigo_operacion", "codigo_titular"),
    columns=(
        ColumnDefinition(
            "fproceso",
            int32(),
            desc="Reporting fproceso in YYYYMM format.",
            min_value=201001,
            max_value=209912,
        ),
        ColumnDefinition("entidad", string(), nullable=True),
        ColumnDefinition("codigo_operacion", string(), nullable=True),
        ColumnDefinition("codigo_titular", string(), nullable=True),
        ColumnDefinition(
            "validaciones_incumplidas",
            array(string()),
            desc="Validation rules violated for this holder or operation and fproceso.",
        ),
    ),
    partition_columns=("fproceso",),
)
