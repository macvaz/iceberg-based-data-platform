"""Shared business keys for raw tables."""

OPERATION_LEVEL_BK = (
    "codigo_entidad",
    "proceso",
    "codigo_operacion",
)

HOLDER_LEVEL_BK = (*OPERATION_LEVEL_BK, "codigo_titular_riesgo")
