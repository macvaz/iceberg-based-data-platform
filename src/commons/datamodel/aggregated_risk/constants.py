"""Constants and official CIR codes for the aggregated risk table."""

from commons.datamodel import Code


class ProductType(Code):
    """Product or operation type."""

    SECURITIES_LENT = ("V19", "Securities lent")
    TRADE_CREDIT_WITH_RECOURSE = ("V24", "Trade credit with recourse")
    TRADE_CREDIT_WITHOUT_RECOURSE = ("V27", "Trade credit without recourse")
    FINANCIAL_CREDIT = ("V32", "Financial credit")
    FINANCE_LEASE_LESSEE = ("V51", "Finance lease (lessee)")
    REVERSE_REPO = (
        "V53",
        "Reverse repurchase agreement (temporary acquisition of assets)",
    )
    DEBT_SECURITIES = ("V54", "Debt securities")
    FINANCIAL_GUARANTEES = ("V55", "Financial guarantees")
    FORWARD_DEPOSITS = ("V62", "Forward deposits")
    NON_FINANCIAL_GUARANTEES_AND_BONDS = (
        "V63",
        "Non-financial guarantees and bonds provided",
    )
    IRREVOCABLE_DOCUMENTARY_CREDITS = ("V67", "Irrevocable documentary credits")
    UNDRAWN_OTHER_COMMITMENTS = ("V68", "Undrawn amount in other commitments")


class InvolvementType(Code):
    """Nature of the holder's involvement in the operation."""

    DIRECT_RISK_HOLDER = ("T11", "Direct-risk holder")
    GUARANTOR = ("T19", "Guarantor")
    BILL_SIGNATURE_COMMITMENT = ("T22", "Commitment of signature on bills")


class JointCollective(Code):
    JOINT = ("T33", "Joint and several (solidario)")
    COLLECTIVE = ("T34", "Collective (colectivo)")


class Currency(Code):
    """Currency in which the operation is denominated at the report date."""

    EUR = ("EUR", "Euro")
    GBP = ("GBP", "Pound sterling")
    SEK = ("SEK", "Swedish krona")
    DKK = ("DKK", "Danish krone")
    NOK = ("NOK", "Norwegian krone")
    USD = ("USD", "US dollar")
    CAD = ("CAD", "Canadian dollar")
    JPY = ("JPY", "Japanese yen")
    CHF = ("CHF", "Swiss franc")
    OTHER = ("999", "Other currencies")


class ResidualMaturity(Code):
    """Time between the data date and the maturity of the operation."""

    UP_TO_3_MONTHS = ("L08", "Up to three months")
    OVER_3_MONTHS_UP_TO_1_YEAR = ("L09", "More than three months and up to one year")
    OVER_1_YEAR_UP_TO_5_YEARS = ("L10", "More than one year and up to five years")
    OVER_5_YEARS = ("L06", "More than five years")
    UNDETERMINED = ("L07", "Undetermined maturity")


class MainCollateralType(Code):
    """Main collateral (real guarantee)."""

    PLEDGE_FINANCIAL_ASSETS = ("G13", "Pledge / financial assets")
    NO_COLLATERAL = ("G19", "No collateral")
    REAL_ESTATE_MORTGAGE = ("G20", "Real estate mortgage")
    OTHER_COLLATERAL = ("G21", "Other collateral")


class MainPersonalGuarantee(Code):
    """Personal guarantee additional to direct-risk holders."""

    PUBLIC_ADMINISTRATIONS = ("G01", "Public administrations guarantee")
    OTHER_PERSONAL_GUARANTEES = ("G10", "Other personal guarantees")
    REPORTING_INSTITUTION_CIR = (
        "G33",
        "Guarantee by an institution reporting to the CIR",
    )
    CESCE_PUBLIC_CREDIT_INSURERS = (
        "G22",
        "CESCE or public companies whose main activity is credit insurance/guarantee",
    )


class GuaranteeCoverage(Code):
    """Coverage of the main collateral or main personal guarantee."""

    FULL = ("E14", "Full: covers the entire drawn and undrawn risk")
    PARTIAL = ("E15", "Partial: covers only part of the drawn and undrawn risk")


class OperationStatus(Code):
    """Operation status. No special status is modelled as null."""

    RESTRUCTURED_RDL_6_2012 = (
        "I16",
        "Operation restructured under Royal Decree-law 6/2012",
    )
    REFINANCED_OR_RESTRUCTURED = (
        "I17",
        "Refinancing operation, refinanced or restructured for other reasons",
    )
    CREDITORS_AGREEMENT = ("I18", "Operation included in a creditors' agreement")
    DEFAULT_90D_TO_4Y = (
        "I19",
        "Other situations with default between more than 90 days and up to four years",
    )
    DEFAULT_OVER_4Y = ("I20", "Other situations with default of more than four years")
    WRITTEN_OFF = ("I21", "Operation written off (en suspenso)")


class RiskType(Code):
    """Derived risk type, based on involvement type."""

    DIRECT = ("DIRECT", "Direct risk")
    INDIRECT = ("INDIRECT", "Indirect risk")


class Col:
    HOLDER_ID = "holder_id"
    DATA_DATE = "data_date"
    PERIOD = "period"
    RISK_TYPE = "risk_type"
    PRODUCT_TYPE = "product_type"
    INVOLVEMENT_TYPE = "involvement_type"
    JOINT_COLLECTIVE = "joint_collective"
    NUM_PARTICIPANTS = "num_participants"
    CURRENCY = "currency"
    RESIDUAL_MATURITY = "residual_maturity"
    MAIN_COLLATERAL_TYPE = "main_collateral_type"
    COLLATERAL_COVERAGE = "collateral_coverage"
    MAIN_PERSONAL_GUARANTEE = "main_personal_guarantee"
    PERSONAL_GUARANTEE_COVERAGE = "personal_guarantee_coverage"
    OPERATION_STATUS = "operation_status"
    DRAWN_TOTAL_KEUR = "drawn_total_keur"
    DRAWN_OVERDUE_KEUR = "drawn_overdue_keur"
    DRAWN_DEFAULT_INTEREST_EXPENSES_KEUR = "drawn_default_interest_expenses_keur"
    UNDRAWN_KEUR = "undrawn_keur"
    DISCLOSURE_SUSPENDED_ART66 = "disclosure_suspended_art66"
    IDENTIFICATION_ERROR = "identification_error"


RISK_TYPE_BY_INVOLVEMENT: dict[str, str] = {
    InvolvementType.DIRECT_RISK_HOLDER.value: RiskType.DIRECT.value,
    InvolvementType.GUARANTOR.value: RiskType.INDIRECT.value,
    InvolvementType.BILL_SIGNATURE_COMMITMENT.value: RiskType.INDIRECT.value,
}

DOMAINS: dict[str, type[Code]] = {
    Col.RISK_TYPE: RiskType,
    Col.PRODUCT_TYPE: ProductType,
    Col.INVOLVEMENT_TYPE: InvolvementType,
    Col.JOINT_COLLECTIVE: JointCollective,
    Col.CURRENCY: Currency,
    Col.RESIDUAL_MATURITY: ResidualMaturity,
    Col.MAIN_COLLATERAL_TYPE: MainCollateralType,
    Col.COLLATERAL_COVERAGE: GuaranteeCoverage,
    Col.MAIN_PERSONAL_GUARANTEE: MainPersonalGuarantee,
    Col.PERSONAL_GUARANTEE_COVERAGE: GuaranteeCoverage,
    Col.OPERATION_STATUS: OperationStatus,
}

DIMENSIONS: tuple[str, ...] = (
    Col.HOLDER_ID,
    Col.DATA_DATE,
    Col.RISK_TYPE,
    Col.PRODUCT_TYPE,
    Col.INVOLVEMENT_TYPE,
    Col.JOINT_COLLECTIVE,
    Col.NUM_PARTICIPANTS,
    Col.CURRENCY,
    Col.RESIDUAL_MATURITY,
    Col.MAIN_COLLATERAL_TYPE,
    Col.COLLATERAL_COVERAGE,
    Col.MAIN_PERSONAL_GUARANTEE,
    Col.PERSONAL_GUARANTEE_COVERAGE,
    Col.OPERATION_STATUS,
)

MEASURES: tuple[str, ...] = (
    Col.DRAWN_TOTAL_KEUR,
    Col.DRAWN_OVERDUE_KEUR,
    Col.DRAWN_DEFAULT_INTEREST_EXPENSES_KEUR,
    Col.UNDRAWN_KEUR,
)

DETAILED_REPORT_THRESHOLD_EUR = 1_000
OVERDUE_DAYS_THRESHOLD = 90
AGGREGATED_AMOUNT_UNIT = "thousand euros"

TOTAL_DOC = (
    "Total current drawn amount: principal (due or not), overdue interest and fees, "
    "default interest and enforceable expenses. Thousand EUR."
)
OVERDUE_DOC = (
    "Of which: overdue amounts (first default older than 90 days). Thousand EUR."
)
DEFAULT_INTEREST_DOC = (
    "Of which: default interest and enforceable expenses "
    "(first default older than 90 days). Thousand EUR."
)
UNDRAWN_DOC = (
    "Undrawn risk. Indirect: maximum guaranteed risk minus guaranteed drawn risk. "
    "Thousand EUR."
)
