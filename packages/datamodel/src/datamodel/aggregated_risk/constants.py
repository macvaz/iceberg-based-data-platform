# ---------------------------------------------------------------------------
# Column names
# ---------------------------------------------------------------------------
HOLDER_ID = "holder_id"
DATE_TIME = "date_time"
MONTH = "month"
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
DIR_DRAWN_TOTAL = "d_drawn_total"
DIR_DRAWN_OVERDUE = "d_drawn_overdue"
DIR_DRAWN_DEFAULT_INTEREST = "d_drawn_default_interest"
DIR_UNDRAWN = "d_undrawn"
IDIR_DRAWN_TOTAL = "i_drawn_total"
IDIR_DRAWN_OVERDUE = "i_drawn_overdue"
IDIR_DRAWN_DEFAULT_INTEREST = "i_drawn_default_interest"
IDIR_UNDRAWN = "i_undrawn"
DISCLOSURE_SUSPENDED_ART66 = "disclosure_suspended_art66"
IDENTIFICATION_ERROR = "identification_error"

# ---------------------------------------------------------------------------
# Table-wise literals
# ---------------------------------------------------------------------------
TABLE_NAME = "aggregated_risk"
DEFAULT_MONTH = 202603
DEFAULT_HOLDER_ID = "ESO12600332"
DEFAULT_FILTER_COLUMNS = f"{MONTH},{HOLDER_ID}"
DEFAULT_FILTER_VALUES = f"{DEFAULT_MONTH},{DEFAULT_HOLDER_ID}"
TABLE_DESC = (
    "CIR aggregated risk report: one row per holder, data date and combination "
    "of the dimension columns. Amounts in thousand EUR."
)

