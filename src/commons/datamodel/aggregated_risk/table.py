"""
PyArrow schema and Lance table metadata for aggregated CIR risk data.
https://sedeelectronica.bde.es/f/websede/INF/Comun/Relcionados/Informes_a_partir_de_enero_2021-documento_explicativo_de_las_claves_utilizadas.pdf
"""


import pyarrow as pa

from commons.datamodel.definitions import ColumnDefinition, TableDefinition

from .constants import *
from .domain import *

COLUMNS = (
    ColumnDefinition(HOLDER_ID, pa.string(),
        desc=HOLDER_DESC),
    ColumnDefinition(DATA_DATE, pa.date32(),
        desc=DATA_DATE_DESC),
    ColumnDefinition(PERIOD, pa.int32(),
        desc=PERIOD_DESC),
    ColumnDefinition(RISK_TYPE, pa.string(), 
        domain=RISK_TYPES,
        desc=RISK_TYPE_DESC),
    ColumnDefinition(PRODUCT_TYPE, pa.string(), 
        domain=PRODUCT_TYPES,
        desc=PRODUCT_TYPE_DESC),
    ColumnDefinition(INVOLVEMENT_TYPE, pa.string(), 
        domain=INVOLVEMENT_TYPE_VALUES,
        desc=INVOLVEMENT_TYPE_DESC),
    ColumnDefinition(JOINT_COLLECTIVE, pa.string(), 
        nullable=True, 
        domain=JOINT_COLLECTIVE_VALUES,
        desc=JOINT_COLLECTIVE_DESC),
    ColumnDefinition(NUM_PARTICIPANTS, pa.int32(), 
        nullable=True,
        desc=NUM_PARTICIPANTS_DESC),
    ColumnDefinition(CURRENCY, pa.string(), 
        domain=CURRENCIES_VALUES,
        desc=CURRENCY_DESC),
    ColumnDefinition(RESIDUAL_MATURITY, pa.string(), 
        domain=RESIDUAL_MATURITY_VALUES,
        desc=RESIDUAL_MATURITY_DESC),
    ColumnDefinition(MAIN_COLLATERAL_TYPE, pa.string(), 
        domain=MAIN_COLLATERAL_TYPE_VALUES,
        desc=MAIN_COLLATERAL_TYPE_DESC),
    ColumnDefinition(COLLATERAL_COVERAGE, pa.string(), 
        nullable=True, 
        domain=GUARANTEE_COVERAGE_VALUES,
        desc=COLLATERAL_COVERAGE_DESC),
    ColumnDefinition(MAIN_PERSONAL_GUARANTEE, pa.string(), 
        nullable=True, 
        domain=MAIN_PERSONAL_GUARANTEE_VALUES,
        desc=MAIN_PERSONAL_GUARANTEE_DESC),
    ColumnDefinition(PERSONAL_GUARANTEE_COVERAGE, pa.string(), 
        nullable=True, 
        domain=GUARANTEE_COVERAGE_VALUES,
        desc=PERSONAL_GUARANTEE_COVERAGE_DESC),
    ColumnDefinition(OPERATION_STATUS, pa.string(), 
        nullable=True, 
        domain=OPERATION_STATUS_VALUES,
        desc=OPERATION_STATUS_DSC),
    ColumnDefinition(DRAWN_TOTAL_KEUR, pa.int64(),
        desc=DRAWN_TOTAL_KEUR_DESC),
    ColumnDefinition(DRAWN_OVERDUE_KEUR, pa.int64(),
        desc=DRAWN_OVERDUE_KEUR_DESC),
    ColumnDefinition(DRAWN_DEFAULT_INTEREST_EXPENSES_KEUR, pa.int64(),
        desc=DRAWN_DEFAULT_INTEREST_EXPENSES_KEUR_DESC),
    ColumnDefinition(UNDRAWN_KEUR, pa.int64(),
        desc=UNDRAWN_KEUR_DESC),
)

# ---------------------------------------------------------------------------
# Table definitions
# ---------------------------------------------------------------------------
AGGREGATED_RISK_TABLE = TableDefinition(
    name="aggregated_risk",
    description=TABLE_DESC,
    columns=COLUMNS,
)


