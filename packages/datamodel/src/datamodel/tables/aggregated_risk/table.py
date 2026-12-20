"""
PyArrow schema and Iceberg table metadata for aggregated CIR risk data.
https://sedeelectronica.bde.es/f/websede/INF/Comun/Relcionados/Informes_a_partir_de_enero_2021-documento_explicativo_de_las_claves_utilizadas.pdf
"""

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import int32, int64, string, timestamp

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
        ColumnDefinition(
            MONTH,
            int32(),
            desc="Reporting month in YYYYMM format.",
            min_value=201001,
            max_value=209912
        ),
        ColumnDefinition(
            HOLDER_ID,
            string(),
            length=11,
            domain_expr="ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN",
        ),
        ColumnDefinition(DATE_TIME, timestamp("us", timezone="UTC")),
        ColumnDefinition(PRODUCT_TYPE, string(), domain=PRODUCT_TYPE_VALUES, length=3),
        ColumnDefinition(
            INVOLVEMENT_TYPE, string(), domain=INVOLVEMENT_TYPE_VALUES, length=3
        ),
        ColumnDefinition(
            JOINT_COLLECTIVE,
            string(),
            nullable=True,
            domain=JOINT_COLLECTIVE_VALUES,
            length=3,
        ),
        ColumnDefinition(NUM_PARTICIPANTS, int32(), nullable=True),
        ColumnDefinition(CURRENCY, string(), domain=CURRENCIES_VALUES, length=3),
        ColumnDefinition(
            RESIDUAL_MATURITY, string(), domain=RESIDUAL_MATURITY_VALUES, length=3
        ),
        ColumnDefinition(
            MAIN_COLLATERAL_TYPE,
            string(),
            domain=MAIN_COLLATERAL_TYPE_VALUES,
            length=3,
        ),
        ColumnDefinition(
            COLLATERAL_COVERAGE,
            string(),
            nullable=True,
            domain=GUARANTEE_COVERAGE_VALUES,
            length=3,
        ),
        ColumnDefinition(
            MAIN_PERSONAL_GUARANTEE,
            string(),
            nullable=True,
            domain=MAIN_PERSONAL_GUARANTEE_VALUES,
            length=3,
        ),
        ColumnDefinition(
            PERSONAL_GUARANTEE_COVERAGE,
            string(),
            nullable=True,
            domain=GUARANTEE_COVERAGE_VALUES,
            length=3,
        ),
        ColumnDefinition(
            OPERATION_STATUS,
            string(),
            nullable=True,
            domain=OPERATION_STATUS_VALUES,
            length=3,
        ),
        ColumnDefinition(DIR_DRAWN_TOTAL, int64()),
        ColumnDefinition(DIR_DRAWN_OVERDUE, int64()),
        ColumnDefinition(DIR_DRAWN_DEFAULT_INTEREST, int64()),
        ColumnDefinition(DIR_UNDRAWN, int64()),
        ColumnDefinition(IDIR_DRAWN_TOTAL, int64()),
        ColumnDefinition(IDIR_DRAWN_OVERDUE, int64()),
        ColumnDefinition(IDIR_DRAWN_DEFAULT_INTEREST, int64()),
        ColumnDefinition(IDIR_UNDRAWN, int64()),
    ),
    partition_columns=(MONTH,),
)
