# ---------------------------------------------------------------------------
# Column names
# ---------------------------------------------------------------------------
IDENTIFICADOR_TITULAR = "codigo_titular"
FECHA_HORA = "fecha_hora"
FPROCESO = "fproceso"
TIPO_RIESGO = "tipo_riesgo"
TIPO_PRODUCTO = "tipo_producto"
NATURALEZA_INTERVENCION = "naturaleza_intervencion"
RELACION_SOLIDARIA_COLECTIVA = "relacion_solidaria_colectiva"
NUMERO_PARTICIPANTES = "numero_participantes"
MONEDA = "moneda"
PLAZO_RESIDUAL = "plazo_residual"
TIPO_GARANTIA_REAL_PRINCIPAL = "tipo_garantia_real_principal"
COBERTURA_GARANTIA_REAL = "cobertura_garantia_real"
TIPO_GARANTIA_PERSONAL_PRINCIPAL = "tipo_garantia_personal_principal"
COBERTURA_GARANTIA_PERSONAL = "cobertura_garantia_personal"
SITUACION_OPERACION = "situacion_operacion"
RIESGO_DIRECTO_DISPUESTO_TOTAL = "riesgo_directo_dispuesto_total"
RIESGO_DIRECTO_DISPUESTO_VENCIDO = "riesgo_directo_dispuesto_vencido"
RIESGO_DIRECTO_INTERESES_DEMORA_DISPUESTO = (
    "riesgo_directo_intereses_demora_dispuesto"
)
RIESGO_DIRECTO_NO_DISPUESTO = "riesgo_directo_no_dispuesto"
RIESGO_INDIRECTO_DISPUESTO_TOTAL = "riesgo_indirecto_dispuesto_total"
RIESGO_INDIRECTO_DISPUESTO_VENCIDO = "riesgo_indirecto_dispuesto_vencido"
RIESGO_INDIRECTO_INTERESES_DEMORA_DISPUESTO = (
    "riesgo_indirecto_intereses_demora_dispuesto"
)
RIESGO_INDIRECTO_NO_DISPUESTO = "riesgo_indirecto_no_dispuesto"
INFORMACION_SUSPENDIDA_ART66 = "informacion_suspendida_art66"
ERROR_IDENTIFICACION = "error_identificacion"

# ---------------------------------------------------------------------------
# Table-wise literals
# ---------------------------------------------------------------------------
TABLE_NAME = "aggregated_risk"
DEFAULT_FPROCESO = 202603
DEFAULT_HOLDER_ID = "ESO12600332"
DEFAULT_FILTER_COLUMNS = f"{FPROCESO},{IDENTIFICADOR_TITULAR}"
DEFAULT_FILTER_VALUES = f"{DEFAULT_FPROCESO},{DEFAULT_HOLDER_ID}"
TABLE_DESC = (
    "CIR aggregated risk report: one row per holder, data date and combination "
    "of the dimension columns. Amounts in thousand EUR."
)

