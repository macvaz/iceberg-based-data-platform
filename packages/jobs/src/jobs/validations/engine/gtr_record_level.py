"""GTR field-level checks on the original fixed-width record, before casting.

These are raw-ingestion checks, not the complete BdE acceptance controls.
Cross-field, cross-record and external-register checks do not run here.
"""

from collections.abc import Sequence

from commons.datamodel.definitions import FileField
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

_REQUIRED_FIELDS = {
    "tipo_registro",
    "referencia_envio",
    "entidad_declarante",
    "fecha_proceso",
    "codigo_persona_cip",
    "motivo_declaracion",
    "apellidos_razon_social",
    "domicilio_informado",
    "provincia_persona",
    "sector_institucional",
    "parte_vinculada",
    "actividad_economica",
    "estado_procedimiento_legal",
}


def full_record() -> Column:
    """Reassemble the fixed-width record from staged columns.

    Declaration staging omits reserved positions 17–19 from ``registro``;
    restore them here so field positions remain aligned with the module layout.
    """
    return F.concat(
        "tipo_registro",
        "referencia_envio",
        "entidad_declarante",
        F.lit("   "),
        "registro",
    )


def _all_predicates(predicates: Sequence[Column]) -> Column:
    """Balance ANDs to stay below Spark Connect's protobuf depth limit."""
    layer = list(predicates)
    while len(layer) > 1:
        layer = [
            layer[index] & layer[index + 1] if index + 1 < len(layer) else layer[index]
            for index in range(0, len(layer), 2)
        ]
    return layer[0]


def split_gtr_record_level(
    dataframe: DataFrame,
    fields: Sequence[FileField],
    record_type: str,
) -> tuple[DataFrame, DataFrame]:
    """Split rows using record length, required fields, formats and code domains.

    Validate source text rather than parsed values: trimming, numeric casts and
    configured defaults must not disguise malformed input. Dynamic domain
    references require reference data and are not evaluated here.
    """
    record = full_record()
    checks = [("LENGTH", F.length(record) == max(f.end_position for f in fields))]
    for field in fields:
        raw = F.substring(record, field.start_position, field.length)
        value = F.trim(raw)
        name = field.field_name
        if name in _REQUIRED_FIELDS:
            checks.append((f"REQUIRED_{name}", value != ""))
        if field.field_format.startswith("9("):
            checks.append((f"NUMERIC_{name}", raw.rlike(r"^[0-9]+$")))
        if field.domain_expr == "EMPTY":
            checks.append((f"RESERVED_{name}", raw == " " * field.length))
        if name == "tipo_registro":
            checks.append(("TYPE", raw == record_type))
        if name == "codigo_persona_cip":
            checks.append(
                (
                    "PERSON_CODE",
                    value.rlike(r"^[A-Z]{2}[A-Z0-9]{9}$"),
                )
            )
        if name == "fecha_proceso":
            checks.append(("PROCESS", value.rlike(r"^[0-9]{4}(0[1-9]|1[0-2])$")))
        # domain + domain_ref denotes a union (e.g. FAxx codes plus CNAE).
        # Do not reject valid external-domain codes against the finite subset.
        if field.domain and not field.domain_ref:
            checks.append(
                (
                    f"DOMAIN_{name}",
                    (value == "")
                    | value.isin([option.code for option in field.domain]),
                )
            )

    violations = F.filter(
        F.array(
            *(
                F.when(
                    ~F.coalesce(predicate, F.lit(False)),
                    F.lit(f"GTR{record_type}_{name}"),
                )
                for name, predicate in checks
            )
        ),
        lambda value: value.isNotNull(),
    )
    # Keep the common valid-row path code-generated and short-circuitable.
    # Construct diagnostic arrays only for rows that actually fail a check.
    passed = _all_predicates(
        [F.coalesce(predicate, F.lit(False)) for _, predicate in checks]
    )
    checked = dataframe.withColumn("validaciones_incumplidas", violations)
    return (
        dataframe.where(passed),
        checked.where(~passed),
    )
