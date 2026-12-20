"""Fixed-width field metadata for CRG Module I records.

Field names and formats are taken from section 6.1 of the CIR
external-use manual, version 01.8. Start positions are 1-based and calculated
from the field widths; each record is 500 characters long.
"""

from commons.datamodel.definitions import FileField

from datamodel.tables.aggregated_risk.domain import (
    COBERTURA_GARANTIA_VALORES,
    IDENTIFICADOR_TITULAR_DOMAIN_EXPR,
    MONEDAS_VALORES,
    NATURALEZA_INTERVENCION_VALORES,
    PLAZO_RESIDUAL_VALORES,
    SITUACION_OPERACION_VALORES,
    TIPO_DE_PRODUCTO_VALORES,
    TIPO_GARANTIA_PERSONAL_PRINCIPAL_VALORES,
    TIPO_GARANTIA_REAL_PRINCIPAL_VALORES,
)

MODULE_I_FIELDS = (
    # DI000 — declaration header
    FileField("DI000", "1", "tipo_registro", "X(05)", 1, 5),
    FileField("DI000", "2", "tipo_declaracion", "X(01)", 6, 1, fixed_value="D"),
    FileField("DI000", "3.1", "fecha_referencia", "9(08)", 7, 8, fixed_value="20261010"),
    FileField("DI000", "3.2", "numero_referencia", "9(02)", 15, 2, fixed_value="00"),
    FileField("DI000", "4", "proceso", "9(06)", 17, 6, fixed_value="202609"),
    FileField("DI000", "5", "codigo_entidad", "X(04)", 23, 4, domain_expr="NNNN"),
    FileField("DI000", "6", "nombre_entidad", "X(60)", 27, 60, fixed_value="BANCO SANTANDER S.A."),
    FileField("DI000", "7", "reservado_notif", "X(05)", 87, 5),
    FileField("DI000", "8", "reservado", "X(409)", 92, 409),
    
    # DIB01 — risk deletion
    FileField("DIB01", "1", "tipo_registro", "X(05)", 1, 5),
    FileField("DIB01", "2", "tipo_declaracion", "X(01)", 6, 1, fixed_value="D"),
    FileField("DIB01", "3,4,5", "reservado_corr", "X(11)", 7, 11, fixed_value="           "),
    FileField("DIB01", "6", "codigo_operacion", "X(60)", 18, 60, domain_expr="OPNNNNNNNNNNNNN"),
    FileField("DIB01", "7", "reservado_notif", "X(75)", 78, 75),
    FileField("DIB01", "8", "reservado", "X(348)", 153, 348),
    
    # DI001 — credit entities operating under free provision of services
    FileField("DI001", "1", "tipo_registro", "X(05)", 1, 5),
    FileField("DI001", "2", "tipo_declaracion", "X(01)", 6, 1, fixed_value="D"),
    FileField("DI001", "3,4,5", "reservado_corr", "X(11)", 7, 11, fixed_value="           "),
    FileField("DI001", "6", "codigo_operacion", "X(60)", 18, 60, domain_expr="OPNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNN"),
    FileField("DI001", "7", "tipo_producto", "X(03)", 78, 3, domain=TIPO_DE_PRODUCTO_VALORES),
    FileField("DI001", "8", "moneda", "X(03)", 81, 3, domain=MONEDAS_VALORES),
    FileField("DI001", "9", "plazo_residual", "X(03)", 84, 3, domain=PLAZO_RESIDUAL_VALORES),
    FileField("DI001", "10", "tipo_garantia_real", "X(03)", 87, 3, domain=TIPO_GARANTIA_REAL_PRINCIPAL_VALORES),
    FileField("DI001", "11", "cobertura_garantia_real", "X(03)", 90, 3, domain=COBERTURA_GARANTIA_VALORES),
    FileField("DI001", "12", "tipo_garantia_personal", "X(03)", 93, 3, domain=TIPO_GARANTIA_PERSONAL_PRINCIPAL_VALORES),
    FileField("DI001", "13", "cobertura_garantia_personal", "X(03)", 96, 3, domain=COBERTURA_GARANTIA_VALORES),
    FileField("DI001", "14", "situacion_operacion", "X(03)", 99, 3, domain=SITUACION_OPERACION_VALORES),
    FileField("DI001", "15", "reservado_notif", "X(75)", 102, 75),
    FileField("DI001", "16", "reservado", "X(324)", 177, 324),
    
    # DI002 — direct risks
    FileField("DI002", "1", "tipo_registro", "X(05)", 1, 5),
    FileField("DI002", "2", "tipo_declaracion", "X(01)", 6, 1, fixed_value="D"),
    FileField("DI002", "3,4,5", "reservado_corr", "X(11)", 7, 11, fixed_value="           "),
    FileField("DI002", "6", "codigo_operacion", "X(60)", 18, 60, domain_expr="OPNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNN"),
    FileField("DI002", "7", "codigo_titular_riesgo", "X(11)", 78, 11, domain_expr=IDENTIFICADOR_TITULAR_DOMAIN_EXPR),
    FileField("DI002", "8", "tipo_intervencion", "X(03)", 89, 3, domain=NATURALEZA_INTERVENCION_VALORES),
    FileField("DI002", "9", "directo_dispuesto_total", "9(12)", 92, 12),
    FileField("DI002", "10", "directo_vencido", "9(12)", 104, 12),
    FileField("DI002", "11", "directo_interes_mora", "9(12)", 116, 12),
    FileField("DI002", "12", "directo_disponible", "9(12)", 128, 12),
    FileField("DI002", "13", "reservado_notif", "X(75)", 140, 75),
    FileField("DI002", "14", "reservado", "X(286)", 215, 286),
    
    # DI003 — indirect risks
    FileField("DI003", "1", "tipo_registro", "X(05)", 1, 5),
    FileField("DI003", "2", "tipo_declaracion", "X(01)", 6, 1, fixed_value="D"),
    FileField("DI003", "3,4,5", "reservado_corr", "X(11)", 7, 11, fixed_value="           "),
    FileField("DI003", "6", "codigo_operacion", "X(60)", 18, 60, domain_expr="OPNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNN"),
    FileField("DI003", "7", "codigo_titular_riesgo", "X(11)", 78, 11, domain_expr=IDENTIFICADOR_TITULAR_DOMAIN_EXPR),
    FileField("DI003", "8", "tipo_intervencion", "X(03)", 89, 3, domain=NATURALEZA_INTERVENCION_VALORES),
    FileField("DI003", "9", "indirecto_dispuesto_total", "9(12)", 92, 12),
    FileField("DI003", "10", "indirecto_vencido", "9(12)", 104, 12),
    FileField("DI003", "11", "indirecto_interes_mora", "9(12)", 116, 12),
    FileField("DI003", "12", "indirecto_disponible", "9(12)", 128, 12),
    FileField("DI003", "13", "reservado_notif", "X(75)", 140, 75),
    FileField("DI003", "14", "reservado", "X(286)", 215, 286),
    
    # ZI990 — completion notification
    FileField("ZI990", "1", "tipo_registro", "X(05)", 1, 5),
    FileField("ZI990", "2", "reservado_notif", "X(75)", 6, 75),
    FileField("ZI990", "3", "reservado", "X(420)", 81, 420),
)

MODULE_I_HEADER_RECORD_TYPE = "DI000"
MODULE_I_DETAIL_RECORD_TYPES = ("DIB01", "DI001", "DI002", "DI003")
MODULE_I_TRAILER_RECORD_TYPE = "ZI990"
MODULE_I_RECORD_ORDER = (
    MODULE_I_HEADER_RECORD_TYPE,
    *MODULE_I_DETAIL_RECORD_TYPES,
    MODULE_I_TRAILER_RECORD_TYPE,
)


__all__ = (
    "MODULE_I_DETAIL_RECORD_TYPES",
    "MODULE_I_FIELDS",
    "MODULE_I_HEADER_RECORD_TYPE",
    "MODULE_I_RECORD_ORDER",
    "MODULE_I_TRAILER_RECORD_TYPE",
    "FileField",
)
