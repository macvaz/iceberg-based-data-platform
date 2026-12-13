"""
PyArrow schema and Iceberg table metadata for aggregated CIR risk data.
https://sedeelectronica.bde.es/f/websede/INF/Comun/Relcionados/Informes_a_partir_de_enero_2021-documento_explicativo_de_las_claves_utilizadas.pdf
"""

import pyarrow as pa

from commons.datamodel.definitions import ColumnDefinition, TableDefinition

from .constants import *
from .domain import *

# ---------------------------------------------------------------------------
# Table definitions
# ---------------------------------------------------------------------------
AGGREGATED_RISK_TABLE = TableDefinition(
    name=TABLE_NAME,
    description=TABLE_DESC,
    format="iceberg",
    business_key=(HOLDER_ID, MONTH),
    records_per_business_key=6,
    columns=(
        ColumnDefinition(MONTH, pa.int32()),
        ColumnDefinition(
            HOLDER_ID,
            pa.string(),
            length=11,
            domain_expr="ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN",
        ),
        ColumnDefinition(DATE_TIME, pa.timestamp("us", tz="UTC")),
        ColumnDefinition(
            PRODUCT_TYPE, pa.string(), domain=PRODUCT_TYPE_VALUES, length=3
        ),
        ColumnDefinition(
            INVOLVEMENT_TYPE, pa.string(), domain=INVOLVEMENT_TYPE_VALUES, length=3
        ),
        ColumnDefinition(
            JOINT_COLLECTIVE,
            pa.string(),
            nullable=True,
            domain=JOINT_COLLECTIVE_VALUES,
            length=3,
        ),
        ColumnDefinition(NUM_PARTICIPANTS, pa.int32(), nullable=True),
        ColumnDefinition(CURRENCY, pa.string(), domain=CURRENCIES_VALUES, length=3),
        ColumnDefinition(
            RESIDUAL_MATURITY, pa.string(), domain=RESIDUAL_MATURITY_VALUES, length=3
        ),
        ColumnDefinition(
            MAIN_COLLATERAL_TYPE,
            pa.string(),
            domain=MAIN_COLLATERAL_TYPE_VALUES,
            length=3,
        ),
        ColumnDefinition(
            COLLATERAL_COVERAGE,
            pa.string(),
            nullable=True,
            domain=GUARANTEE_COVERAGE_VALUES,
            length=3,
        ),
        ColumnDefinition(
            MAIN_PERSONAL_GUARANTEE,
            pa.string(),
            nullable=True,
            domain=MAIN_PERSONAL_GUARANTEE_VALUES,
            length=3,
        ),
        ColumnDefinition(
            PERSONAL_GUARANTEE_COVERAGE,
            pa.string(),
            nullable=True,
            domain=GUARANTEE_COVERAGE_VALUES,
            length=3,
        ),
        ColumnDefinition(
            OPERATION_STATUS,
            pa.string(),
            nullable=True,
            domain=OPERATION_STATUS_VALUES,
            length=3,
        ),
        ColumnDefinition(DIR_DRAWN_TOTAL, pa.int64()),
        ColumnDefinition(DIR_DRAWN_OVERDUE, pa.int64()),
        ColumnDefinition(DIR_DRAWN_DEFAULT_INTEREST, pa.int64()),
        ColumnDefinition(DIR_UNDRAWN, pa.int64()),
        ColumnDefinition(IDIR_DRAWN_TOTAL, pa.int64()),
        ColumnDefinition(IDIR_DRAWN_OVERDUE, pa.int64()),
        ColumnDefinition(IDIR_DRAWN_DEFAULT_INTEREST, pa.int64()),
        ColumnDefinition(IDIR_UNDRAWN, pa.int64()),
    ),
    partition_columns=(MONTH,),
)
