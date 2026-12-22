"""Business key definitions shared by table definitions."""

OPERATION_LEVEL_BK = (
    "codigo_entidad",
    "proceso",
    "codigo_operacion",
)

HOLDER_LEVEL_BK = (*OPERATION_LEVEL_BK, "codigo_titular_riesgo")

RIESGO_AGREGADO_BK = ("codigo_titular", "fproceso")

RESULTADO_VALIDACIONES_BK = (
    "fproceso",
    "entidad",
    "codigo_operacion",
    "codigo_titular",
)
