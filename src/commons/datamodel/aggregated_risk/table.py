"""
PyArrow schema and Lance table metadata for aggregated CIR risk data.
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
    name="aggregated_risk",
    description=TABLE_DESC,
    columns=(
        ColumnDefinition(HOLDER_ID, pa.string()),
        ColumnDefinition(DATE_TIME, pa.date32()),
        ColumnDefinition(PERIOD, pa.int32()),
        ColumnDefinition(RISK_TYPE, pa.string()),
        ColumnDefinition(PRODUCT_TYPE, pa.string(),
            domain=PRODUCT_TYPE_VALUES, 
            length=3),
        ColumnDefinition(INVOLVEMENT_TYPE, pa.string(),
            domain=INVOLVEMENT_TYPE_VALUES, 
            length=3),
        ColumnDefinition(JOINT_COLLECTIVE, pa.string(),
            nullable=True,
            domain=JOINT_COLLECTIVE_VALUES, 
            length=3),
        ColumnDefinition(NUM_PARTICIPANTS, pa.int32(),
            nullable=True),
        ColumnDefinition(CURRENCY, pa.string(),
            domain=CURRENCIES_VALUES, 
            length=3),
        ColumnDefinition(RESIDUAL_MATURITY, pa.string(),
            domain=RESIDUAL_MATURITY_VALUES, 
            length=3),
        ColumnDefinition(MAIN_COLLATERAL_TYPE, pa.string(),
            domain=MAIN_COLLATERAL_TYPE_VALUES, 
            length=3),
        ColumnDefinition(COLLATERAL_COVERAGE, pa.string(),
            nullable=True,
            domain=GUARANTEE_COVERAGE_VALUES, 
            length=3),
        ColumnDefinition(MAIN_PERSONAL_GUARANTEE, pa.string(),
            nullable=True,
            domain=MAIN_PERSONAL_GUARANTEE_VALUES, 
            length=3),
        ColumnDefinition(PERSONAL_GUARANTEE_COVERAGE, pa.string(),
            nullable=True,
            domain=GUARANTEE_COVERAGE_VALUES, 
            length=3),
        ColumnDefinition(OPERATION_STATUS, pa.string(),
            nullable=True,
            domain=OPERATION_STATUS_VALUES,
            length=3),
        ColumnDefinition(DRAWN_TOTAL_KEUR, pa.int64()),
        ColumnDefinition(DRAWN_OVERDUE_KEUR, pa.int64()),
        ColumnDefinition(DRAWN_DEFAULT_INTEREST_EXPENSES_KEUR, pa.int64()),
        ColumnDefinition(UNDRAWN_KEUR, pa.int64()),
    )
)
