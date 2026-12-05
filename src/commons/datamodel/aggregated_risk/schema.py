"""
PyArrow schema and Lance table metadata for aggregated CIR risk data.
https://sedeelectronica.bde.es/f/websede/INF/Comun/Relcionados/Informes_a_partir_de_enero_2021-documento_explicativo_de_las_claves_utilizadas.pdf
"""

import pyarrow as pa

from commons.lance.table_metadata import PartitionColumn, TableMetadata

from .constants import (
    AGGREGATED_AMOUNT_UNIT,
    Col,
)

AGGREGATED_RISK_SCHEMA = pa.schema(
    [
        pa.field(Col.HOLDER_ID, pa.string(), nullable=False),
        pa.field(Col.DATA_DATE, pa.date32(), nullable=False),
        pa.field(Col.PERIOD, pa.int32(), nullable=False),
        pa.field(Col.RISK_TYPE, pa.string(), nullable=False),
        pa.field(Col.PRODUCT_TYPE, pa.string(), nullable=False),
        pa.field(Col.INVOLVEMENT_TYPE, pa.string(), nullable=False),
        pa.field(Col.JOINT_COLLECTIVE, pa.string(), nullable=True),
        pa.field(Col.NUM_PARTICIPANTS, pa.int32(), nullable=True),
        pa.field(Col.CURRENCY, pa.string(), nullable=False),
        pa.field(Col.RESIDUAL_MATURITY, pa.string(), nullable=False),
        pa.field(Col.MAIN_COLLATERAL_TYPE, pa.string(), nullable=False),
        pa.field(Col.COLLATERAL_COVERAGE, pa.string(), nullable=True),
        pa.field(Col.MAIN_PERSONAL_GUARANTEE, pa.string(), nullable=True),
        pa.field(Col.PERSONAL_GUARANTEE_COVERAGE, pa.string(), nullable=True),
        pa.field(Col.OPERATION_STATUS, pa.string(), nullable=True),
        pa.field(Col.DRAWN_TOTAL_KEUR, pa.int64(), nullable=False),
        pa.field(Col.DRAWN_OVERDUE_KEUR, pa.int64(), nullable=False),
        pa.field(Col.DRAWN_DEFAULT_INTEREST_EXPENSES_KEUR, pa.int64(), nullable=False),
        pa.field(Col.UNDRAWN_KEUR, pa.int64(), nullable=False),
    ],
    metadata={
        "source": "BdE CIR - Risk report, codes (periods >= 2021-01)",
        "report_type": "aggregated",
        "amount_unit": AGGREGATED_AMOUNT_UNIT,
    },
)

AGGREGATED_RISK_TABLE = TableMetadata(
    name="aggregated_risk",
    namespace="curated",
    schema=AGGREGATED_RISK_SCHEMA,
    partition_columns=(PartitionColumn(Col.PERIOD, "identity"),),
)


def empty_table() -> pa.Table:
    return AGGREGATED_RISK_SCHEMA.empty_table()
