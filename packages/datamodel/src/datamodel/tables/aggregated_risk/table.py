"""
https://sedeelectronica.bde.es/f/websede/INF/Comun/Relcionados/Informes_a_partir_de_enero_2021-documento_explicativo_de_las_claves_utilizadas.pdf
"""

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import int32, int64, string, timestamp

from .constants import *
from .domain import *

# ---------------------------------------------------------------------------
# Table definitions
# ---------------------------------------------------------------------------
AGGREGATED_RISK_TABLE = TableDefinition(
    name=TABLE_NAME,
    description=TABLE_DESC,
    format="iceberg",
    business_key=(IDENTIFICADOR_TITULAR, FPROCESO),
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
            domain_expr=IDENTIFICADOR_TITULAR_DOMAIN_EXPR,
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
