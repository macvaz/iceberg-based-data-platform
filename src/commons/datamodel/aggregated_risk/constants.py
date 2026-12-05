# ---------------------------------------------------------------------------
# Column names
# ---------------------------------------------------------------------------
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

# ---------------------------------------------------------------------------
# Descriptions
# ---------------------------------------------------------------------------
TABLE_DESC = (
    "CIR aggregated risk report: one row per holder, data date and combination "
    "of the dimension columns. Amounts in thousand EUR."
)

HOLDER_DESC = "Identifier of the report holder (modelling decision)."
DATA_DATE_DESC = "Last business day of the month the data refers to."
PERIOD_DESC = "YYYYMM period derived from data_date (useful for partitioning)."
RISK_TYPE_DESC = "Direct or indirect risk, derived from involvement_type."
PRODUCT_TYPE_DESC = "Product/operation type."
INVOLVEMENT_TYPE_DESC = "Nature of the holder's involvement in the operation."
JOINT_COLLECTIVE_DESC = "Joint or collective operation; null if neither."
NUM_PARTICIPANTS_DESC = "Number of joint/collective participants; null if not applicable."
CURRENCY_DESC = "Currency of the operation at the report date."
RESIDUAL_MATURITY_DESC = "Time between the data date and the maturity of the operation."
MAIN_COLLATERAL_TYPE_DESC = "Main collateral (real guarantee)."
COLLATERAL_COVERAGE_DESC = "Coverage of the main collateral; null if no collateral."
MAIN_PERSONAL_GUARANTEE_DESC = "Personal guarantee additional to that of the direct-risk holders; null = none."
PERSONAL_GUARANTEE_COVERAGE_DESC = "Coverage of the main personal guarantee; null if none."
OPERATION_STATUS_DESC = "Operation status; null = performing."
DRAWN_TOTAL_KEUR_DESC = (
    "Total current drawn amount: principal (due or not), overdue interest and fees, "
    "default interest and enforceable expenses. Thousand EUR."
)
DRAWN_OVERDUE_KEUR_DESC = "Of which: overdue amounts (first default older than 90 days). Thousand EUR."
DRAWN_DEFAULT_INTEREST_EXPENSES_KEUR_DESC = (
    "Of which: default interest and enforceable expenses "
    "(first default older than 90 days). Thousand EUR."
)
UNDRAWN_KEUR_DESC = (
    "Undrawn risk. Indirect: maximum guaranteed risk minus guaranteed "
    "drawn risk. Thousand EUR."
)
