"""
https://sedeelectronica.bde.es/f/websede/INF/Comun/Relcionados/Informes_a_partir_de_enero_2021-documento_explicativo_de_las_claves_utilizadas.pdf
"""

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import int32, int64, string, timestamp

from datamodel.domains.cirbe import (
    COBERTURA_GARANTIA_VALORES,
    MONEDAS_VALORES,
    NATURALEZA_INTERVENCION_VALORES,
    PLAZO_RESIDUAL_VALORES,
    RELACION_SOLIDARIA_COLECTIVA_VALORES,
    SITUACION_OPERACION_VALORES,
    TIPO_DE_PRODUCTO_VALORES,
    TIPO_GARANTIA_PERSONAL_PRINCIPAL_VALORES,
    TIPO_GARANTIA_REAL_PRINCIPAL_VALORES,
)
from datamodel.domains.expr import TITULAR_EXPR
from datamodel.tables.business_keys import RIESGO_AGREGADO_BK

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
TABLE_NAME = "riesgo_agregado"
DEFAULT_FPROCESO = 202603
DEFAULT_HOLDER_ID = "ESO12600332"
DEFAULT_FILTER_COLUMNS = f"{FPROCESO},{IDENTIFICADOR_TITULAR}"
DEFAULT_FILTER_VALUES = f"{DEFAULT_FPROCESO},{DEFAULT_HOLDER_ID}"
TABLE_DESC = (
    "CIR aggregated risk table: one row per combination of holder, date and risk dimensional columns"
)

# ---------------------------------------------------------------------------
# Table definitions
# ---------------------------------------------------------------------------
RIESGO_AGREGADO_TABLE = TableDefinition(
    name=TABLE_NAME,
    description=TABLE_DESC,
    format="iceberg",
    business_key=RIESGO_AGREGADO_BK,
    records_per_business_key=6,
    columns=(
        ColumnDefinition(
            FPROCESO,
            int32(),
            desc="Reporting fproceso in YYYYMM format.",
            min_value=201001,
            max_value=209912,
        ),
        ColumnDefinition(
            IDENTIFICADOR_TITULAR,
            string(),
            length=11,
            domain_expr=TITULAR_EXPR,
        ),
        ColumnDefinition(FECHA_HORA, timestamp("us", timezone="UTC")),
        ColumnDefinition(
            TIPO_PRODUCTO,
            string(),
            domain=TIPO_DE_PRODUCTO_VALORES,
            length=3,
        ),
        ColumnDefinition(
            NATURALEZA_INTERVENCION,
            string(),
            domain=NATURALEZA_INTERVENCION_VALORES,
            length=3,
        ),
        ColumnDefinition(
            RELACION_SOLIDARIA_COLECTIVA,
            string(),
            nullable=True,
            domain=RELACION_SOLIDARIA_COLECTIVA_VALORES,
            length=3,
        ),
        ColumnDefinition(NUMERO_PARTICIPANTES, int32(), nullable=True),
        ColumnDefinition(
            MONEDA,
            string(),
            domain=MONEDAS_VALORES,
            length=3,
        ),
        ColumnDefinition(
            PLAZO_RESIDUAL,
            string(),
            domain=PLAZO_RESIDUAL_VALORES,
            length=3,
        ),
        ColumnDefinition(
            TIPO_GARANTIA_REAL_PRINCIPAL,
            string(),
            domain=TIPO_GARANTIA_REAL_PRINCIPAL_VALORES,
            length=3,
        ),
        ColumnDefinition(
            COBERTURA_GARANTIA_REAL,
            string(),
            nullable=True,
            domain=COBERTURA_GARANTIA_VALORES,
            length=3,
        ),
        ColumnDefinition(
            TIPO_GARANTIA_PERSONAL_PRINCIPAL,
            string(),
            nullable=True,
            domain=TIPO_GARANTIA_PERSONAL_PRINCIPAL_VALORES,
            length=3,
        ),
        ColumnDefinition(
            COBERTURA_GARANTIA_PERSONAL,
            string(),
            nullable=True,
            domain=COBERTURA_GARANTIA_VALORES,
            length=3,
        ),
        ColumnDefinition(
            SITUACION_OPERACION,
            string(),
            nullable=True,
            domain=SITUACION_OPERACION_VALORES,
            length=3,
        ),
        ColumnDefinition(RIESGO_DIRECTO_DISPUESTO_TOTAL, int64()),
        ColumnDefinition(RIESGO_DIRECTO_DISPUESTO_VENCIDO, int64()),
        ColumnDefinition(RIESGO_DIRECTO_INTERESES_DEMORA_DISPUESTO, int64()),
        ColumnDefinition(RIESGO_DIRECTO_NO_DISPUESTO, int64()),
        ColumnDefinition(RIESGO_INDIRECTO_DISPUESTO_TOTAL, int64()),
        ColumnDefinition(RIESGO_INDIRECTO_DISPUESTO_VENCIDO, int64()),
        ColumnDefinition(RIESGO_INDIRECTO_INTERESES_DEMORA_DISPUESTO, int64()),
        ColumnDefinition(RIESGO_INDIRECTO_NO_DISPUESTO, int64()),
    ),
    partition_columns=(FPROCESO,),
)
