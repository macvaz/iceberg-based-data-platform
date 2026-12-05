"""
PyArrow schema and Lance table metadata for aggregated CIR risk data.
https://sedeelectronica.bde.es/f/websede/INF/Comun/Relcionados/Informes_a_partir_de_enero_2021-documento_explicativo_de_las_claves_utilizadas.pdf
"""

import pyarrow as pa

from commons.datamodel import Code
from commons.lance.table_metadata import PartitionColumn, TableMetadata

from .constants import (
    AGGREGATED_AMOUNT_UNIT,
    DOMAINS,
    MEASURES,
    RISK_TYPE_BY_INVOLVEMENT,
    Col,
    Currency,
    GuaranteeCoverage,
    InvolvementType,
    JointCollective,
    MainCollateralType,
    MainPersonalGuarantee,
    OperationStatus,
    ProductType,
    ResidualMaturity,
    RiskType,
)


def _field(name: str, dtype: pa.DataType, nullable: bool, doc: str) -> pa.Field:
    return pa.field(name, dtype, nullable=nullable, metadata={"doc": doc})


def _bounded_string_field(
    name: str, max_length: int, nullable: bool, doc: str
) -> pa.Field:
    """Use PyArrow string with an application-level maximum-length metadata hint."""
    return pa.field(
        name,
        pa.string(),
        nullable=nullable,
        metadata={"doc": doc, "max_length": str(max_length)},
    )


def _code_field(name: str, code_type: type[Code], nullable: bool, doc: str) -> pa.Field:
    max_length = max(len(code) for code in code_type.codes())
    return _bounded_string_field(name, max_length, nullable, doc)


AGGREGATED_RISK_SCHEMA = pa.schema(
    [
        _bounded_string_field(
            Col.HOLDER_ID,
            11,
            False,
            "Identifier of the report holder (modelling decision).",
        ),
        _field(
            Col.DATA_DATE,
            pa.date32(),
            False,
            "Last business day of the month the data refers to.",
        ),
        _field(
            Col.PERIOD,
            pa.int32(),
            False,
            "YYYYMM period derived from data_date (useful for partitioning).",
        ),
        _code_field(
            Col.RISK_TYPE,
            RiskType,
            False,
            "Direct or indirect risk, derived from involvement_type.",
        ),
        _code_field(
            Col.PRODUCT_TYPE, ProductType, False, "Official CIR product/operation type."
        ),
        _code_field(
            Col.INVOLVEMENT_TYPE,
            InvolvementType,
            False,
            "Official CIR nature of holder involvement.",
        ),
        _code_field(
            Col.JOINT_COLLECTIVE,
            JointCollective,
            True,
            "Official CIR joint/collective type; null if neither.",
        ),
        _field(
            Col.NUM_PARTICIPANTS,
            pa.int32(),
            True,
            "Number of joint/collective participants; null if not applicable.",
        ),
        _code_field(Col.CURRENCY, Currency, False, "Official CIR currency code."),
        _code_field(
            Col.RESIDUAL_MATURITY,
            ResidualMaturity,
            False,
            "Official CIR residual-maturity code.",
        ),
        _code_field(
            Col.MAIN_COLLATERAL_TYPE,
            MainCollateralType,
            False,
            "Official CIR main-collateral code.",
        ),
        _code_field(
            Col.COLLATERAL_COVERAGE,
            GuaranteeCoverage,
            True,
            "Official CIR guarantee coverage; null if no collateral.",
        ),
        _code_field(
            Col.MAIN_PERSONAL_GUARANTEE,
            MainPersonalGuarantee,
            True,
            "Official CIR personal-guarantee code; null = no personal guarantee.",
        ),
        _code_field(
            Col.PERSONAL_GUARANTEE_COVERAGE,
            GuaranteeCoverage,
            True,
            "Official CIR guarantee coverage; null if no personal guarantee.",
        ),
        _code_field(
            Col.OPERATION_STATUS,
            OperationStatus,
            True,
            "Official CIR operation-status code; null = no special status.",
        ),
        _field(
            Col.DRAWN_TOTAL_KEUR,
            pa.int64(),
            False,
            "Total current drawn amount. Thousand EUR.",
        ),
        _field(
            Col.DRAWN_OVERDUE_KEUR,
            pa.int64(),
            False,
            "Of which: overdue amounts. Thousand EUR.",
        ),
        _field(
            Col.DRAWN_DEFAULT_INTEREST_EXPENSES_KEUR,
            pa.int64(),
            False,
            "Of which: default interest and enforceable expenses. Thousand EUR.",
        ),
        _field(Col.UNDRAWN_KEUR, pa.int64(), False, "Undrawn risk. Thousand EUR."),
    ],
    metadata={
        "source": "BdE CIR - Risk report, codes (periods >= 2021-01)",
        "report_type": "aggregated",
        "amount_unit": AGGREGATED_AMOUNT_UNIT,
    },
)

AGGREGATED_REPORT_HEADER_SCHEMA = pa.schema(
    [
        _bounded_string_field(
            Col.HOLDER_ID, 11, False, "Identifier of the report holder."
        ),
        _field(
            Col.DATA_DATE, pa.date32(), False, "Last business day of the report month."
        ),
        _field(Col.PERIOD, pa.int32(), False, "YYYYMM period."),
        _field(
            Col.DISCLOSURE_SUSPENDED_ART66,
            pa.bool_(),
            False,
            "Disclosure suspended under article 66.",
        ),
        _field(
            Col.IDENTIFICATION_ERROR,
            pa.bool_(),
            False,
            "Identification error provided by a reporting institution.",
        ),
    ],
    metadata={
        "source": "BdE CIR - Risk report, specific messages of the aggregated report"
    },
)

AGGREGATED_RISK_TABLE = TableMetadata(
    name="aggregated_risk",
    namespace="curated",
    schema=AGGREGATED_RISK_SCHEMA,
    partition_columns=(PartitionColumn(Col.PERIOD, "identity"),),
)


def validate_table(table: pa.Table) -> list[str]:
    """Return validation problems found in an aggregated-risk table."""
    errors: list[str] = []

    if not table.schema.equals(AGGREGATED_RISK_SCHEMA, check_metadata=False):
        return ["Schema does not match AGGREGATED_RISK_SCHEMA"]

    rows = table.to_pylist()

    for column, domain in DOMAINS.items():
        count = sum(
            1
            for row in rows
            if row[column] is not None and row[column] not in domain.codes()
        )
        if count:
            errors.append(f"{column}: {count} values outside the domain")

    risk_type_count = 0
    for row in rows:
        involvement = row[Col.INVOLVEMENT_TYPE]
        risk = RISK_TYPE_BY_INVOLVEMENT.get(involvement)
        if risk is not None and row[Col.RISK_TYPE] != risk:
            risk_type_count += 1
    if risk_type_count:
        errors.append(
            f"{risk_type_count} rows with involvement and risk_type inconsistency"
        )

    unmarked_count = sum(
        1
        for row in rows
        if row[Col.JOINT_COLLECTIVE] is None and row[Col.NUM_PARTICIPANTS] is not None
    )
    if unmarked_count:
        errors.append("num_participants set without joint_collective")

    for row in rows:
        drawn_total = row[Col.DRAWN_TOTAL_KEUR]
        drawn_overdue = row[Col.DRAWN_OVERDUE_KEUR]

        if (
            drawn_overdue is not None
            and drawn_total is not None
            and drawn_overdue > drawn_total
        ):
            errors.append("drawn_overdue greater than drawn_total")
            break

    for row in rows:
        drawn_overdue = row[Col.DRAWN_OVERDUE_KEUR]
        default_expenses = row[Col.DRAWN_DEFAULT_INTEREST_EXPENSES_KEUR]

        if (
            default_expenses is not None
            and drawn_overdue is not None
            and default_expenses > drawn_overdue
        ):
            errors.append("default interest and expenses greater than drawn_overdue")
            break

    for measure in MEASURES:
        count = sum(1 for row in rows if row[measure] is not None and row[measure] < 0)
        if count:
            errors.append(f"{measure}: {count} negative amounts")

    return errors


def empty_table() -> pa.Table:
    return AGGREGATED_RISK_SCHEMA.empty_table()
