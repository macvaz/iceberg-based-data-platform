"""
PyArrow schema and Lance table metadata for aggregated CIR risk data.
https://sedeelectronica.bde.es/f/websede/INF/Comun/Relcionados/Informes_a_partir_de_enero_2021-documento_explicativo_de_las_claves_utilizadas.pdf
"""

import pyarrow as pa

from commons.lance.table_metadata import PartitionColumn, TableMetadata

from .constants import (
    AGGREGATED_AMOUNT_UNIT,
    DEFAULT_INTEREST_DOC,
    OVERDUE_DOC,
    TOTAL_DOC,
    UNDRAWN_DOC,
    Col,
)


def _f(name: str, dtype: pa.DataType, nullable: bool, doc: str) -> pa.Field:
    return pa.field(name, dtype, nullable=nullable, metadata={"doc": doc})


AGGREGATED_RISK_SCHEMA = pa.schema(
    [
        _f(Col.HOLDER_ID, pa.string(), False, "Identifier of the report holder (modelling decision)."),
        _f(Col.DATA_DATE, pa.date32(), False, "Last business day of the month the data refers to."),
        _f(Col.PERIOD, pa.int32(), False, "YYYYMM period derived from data_date (useful for partitioning)."),
        _f(Col.RISK_TYPE, pa.string(), False, "DIRECT / INDIRECT, derived from involvement_type."),
        _f(Col.PRODUCT_TYPE, pa.string(), False, "Product/operation type (V19..V68)."),
        _f(Col.INVOLVEMENT_TYPE, pa.string(), False, "T11 direct, T19 guarantor, T22 bill signature commitment."),
        _f(Col.JOINT_COLLECTIVE, pa.string(), True, "T33 joint, T34 collective; null if neither."),
        _f(Col.NUM_PARTICIPANTS, pa.int32(), True, "Number of joint/collective participants; null if not applicable."),
        _f(Col.CURRENCY, pa.string(), False, "Currency of the operation (EUR, GBP, ..., 999 other)."),
        _f(Col.RESIDUAL_MATURITY, pa.string(), False, "Residual maturity (L06..L10)."),
        _f(Col.MAIN_COLLATERAL_TYPE, pa.string(), False, "Main collateral type (G13, G19, G20, G21)."),
        _f(Col.COLLATERAL_COVERAGE, pa.string(), True, "E14 full / E15 partial; null if no collateral."),
        _f(Col.MAIN_PERSONAL_GUARANTEE, pa.string(), True, "G01, G10, G22, G33; null = no personal guarantee."),
        _f(Col.PERSONAL_GUARANTEE_COVERAGE, pa.string(), True, "E14 full / E15 partial; null if no personal guarantee."),
        _f(Col.OPERATION_STATUS, pa.string(), True, "I16..I21; null = no special status."),
        _f(Col.DRAWN_TOTAL_KEUR, pa.int64(), False, TOTAL_DOC),
        _f(Col.DRAWN_OVERDUE_KEUR, pa.int64(), False, OVERDUE_DOC),
        _f(Col.DRAWN_DEFAULT_INTEREST_EXPENSES_KEUR, pa.int64(), False, DEFAULT_INTEREST_DOC),
        _f(Col.UNDRAWN_KEUR, pa.int64(), False, UNDRAWN_DOC),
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
