from collections import Counter
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

FIXTURE_SCHEMAS = {
    "tmp/20261224/CRG/Modulo_I/declaraciones.csv": """
        presentadora STRING, modulo STRING, fecha_envio DATE, envio STRING,
        orden_linea INT, tipo_registro STRING, registro STRING
    """,
    "tmp/20261224/CRG/Modulo_I/declaraciones_invalidas.csv": """
        entity STRING, module STRING
    """,
    "tmp/20261224/GTR/Modulo_A1/declaraciones.csv": """
        presentadora STRING, modulo STRING, fecha_envio DATE, envio STRING,
        orden_linea INT, tipo_registro STRING, referencia_envio STRING,
        entidad_declarante STRING, registro STRING
    """,
    "tmp/20261224/GTR/Modulo_A1/declaraciones_invalidas.csv": """
        entity STRING, module STRING
    """,
    "raw/di001.csv": """
        codigo_entidad STRING, proceso INT, codigo_operacion STRING,
        tipo_registro STRING, tipo_declaracion STRING, tipo_producto STRING,
        moneda STRING, plazo_residual STRING,
        tipo_garantia_real STRING, cobertura_garantia_real STRING,
        tipo_garantia_personal STRING, cobertura_garantia_personal STRING,
        situacion_operacion STRING, fecha_referencia INT,
        numero_referencia TINYINT, nombre_entidad STRING
    """,
    "raw/di002.csv": """
        codigo_entidad STRING, proceso INT, codigo_operacion STRING,
        codigo_titular_riesgo STRING, tipo_registro STRING,
        tipo_declaracion STRING, tipo_intervencion STRING,
        directo_dispuesto_total BIGINT,
        directo_vencido BIGINT, directo_interes_mora BIGINT,
        directo_disponible BIGINT, fecha_referencia INT,
        numero_referencia TINYINT, nombre_entidad STRING
    """,
    "raw/di003.csv": """
        codigo_entidad STRING, proceso INT, codigo_operacion STRING,
        codigo_titular_riesgo STRING, tipo_registro STRING,
        tipo_declaracion STRING, tipo_intervencion STRING,
        indirecto_dispuesto_total BIGINT,
        indirecto_vencido BIGINT, indirecto_interes_mora BIGINT,
        indirecto_disponible BIGINT, fecha_referencia INT,
        numero_referencia TINYINT, nombre_entidad STRING
    """,
    "raw/gtr21.csv": """
        tipo_registro STRING, referencia_envio STRING,
        entidad_declarante STRING, fproceso STRING, codigo_persona_cip STRING,
        motivo_declaracion STRING, apellidos_razon_social STRING,
        nombre_persona STRING, domicilio_informado STRING, tipo_via STRING,
        nombre_via STRING, numero_via STRING, bloque_portal STRING,
        planta STRING, puerta STRING, municipio STRING, poblacion STRING,
        codigo_postal STRING, pais_domicilio STRING, provincia_persona STRING,
        sector_institucional STRING, parte_vinculada STRING,
        actividad_economica STRING, estado_procedimiento_legal STRING,
        fecha_incoacion_procedimiento_legal INT, fecha_nacimiento INT,
        pais_nacimiento STRING, sexo STRING, forma_juridica STRING,
        codigo_lei STRING, sede_central STRING,
        codigo_entidad_matriz_inmediata STRING,
        codigo_entidad_matriz_ultima STRING,
        vinculacion_administraciones_publicas STRING, tamano_empresa STRING,
        fecha_tamano_empresa INT, numero_empleados INT, balance_total BIGINT,
        importe_neto_cifra_negocio_individual BIGINT,
        fecha_datos_financieros_individuales INT,
        importe_neto_cifra_negocio_consolidado BIGINT,
        fecha_datos_financieros_consolidados INT, nif_nie STRING,
        codigo_anterior_banco_espana STRING, datos_mensaje STRING, resto STRING
    """,
    "exposed/operaciones_titular.csv": """
        fproceso INT, codigo_titular STRING, codigo_operacion STRING,
        entidad STRING, fecha_hora TIMESTAMP, tipo_producto STRING,
        naturaleza_intervencion STRING, relacion_solidaria_colectiva STRING,
        numero_participantes INT, moneda STRING, plazo_residual STRING,
        tipo_garantia_real_principal STRING, cobertura_garantia_real STRING,
        tipo_garantia_personal_principal STRING,
        cobertura_garantia_personal STRING, situacion_operacion STRING,
        riesgo_directo_dispuesto_total BIGINT,
        riesgo_directo_dispuesto_vencido BIGINT,
        riesgo_directo_intereses_demora_dispuesto BIGINT,
        riesgo_directo_no_dispuesto BIGINT,
        riesgo_indirecto_dispuesto_total BIGINT,
        riesgo_indirecto_dispuesto_vencido BIGINT,
        riesgo_indirecto_intereses_demora_dispuesto BIGINT,
        riesgo_indirecto_no_dispuesto BIGINT
    """,
}


@pytest.fixture(scope="session")
def fixtures_root():
    return Path(__file__).resolve().parents[3] / "fixtures"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[1]")
        .appName("jobs-unit-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def read_fixture(spark, fixtures_root):
    def read(relative_path):
        path = str(fixtures_root / relative_path)
        if relative_path.endswith(".csv"):
            schema = FIXTURE_SCHEMAS.get(relative_path)
            if schema is None:
                raise ValueError(f"No explicit schema for CSV fixture: {relative_path}")
            return (
                spark.read.schema(StructType.fromDDL(schema))
                .option("header", "true")
                .option("sep", ";")
                .option("dateFormat", "yyyy-MM-dd")
                .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
                .option("nullValue", r"\N")
                .option("ignoreLeadingWhiteSpace", "false")
                .option("ignoreTrailingWhiteSpace", "false")
                .csv(path)
            )
        return spark.read.parquet(path)

    return read


@pytest.fixture
def assert_frames_equal():
    def compare(actual, expected, *, ignore_column_order=False):
        # Parquet reads relax nullability; names, types and values must match.
        if ignore_column_order:
            assert set(actual.columns) == set(expected.columns)
            columns = sorted(expected.columns)
            actual, expected = actual.select(*columns), expected.select(*columns)
        assert [(field.name, field.dataType) for field in actual.schema] == [
            (field.name, field.dataType) for field in expected.schema
        ]
        # Counters preserve duplicates without depending on Spark row order.
        assert Counter(map(tuple, actual.collect())) == Counter(
            map(tuple, expected.collect())
        )

    return compare


@pytest.fixture
def replace_declaration_fields():
    """Mutate a fixture record while preserving its fixed-width layout."""

    def replace(row, module, **values):
        row = row.asDict() if hasattr(row, "asDict") else dict(row)
        is_gtr = module.application.lower() == "gtr"
        prefix = row["tipo_registro"]
        if is_gtr:
            prefix += row["referencia_envio"] + row["entidad_declarante"]
            prefix += "   "
        line = prefix + row["registro"]
        fields = {
            field.field_name: field
            for field in module.fields
            if field.record_type == row["tipo_registro"]
        }
        for name, value in values.items():
            field = fields[name]
            value = str(value)
            assert len(value) <= field.length
            start = field.start_position - 1
            line = (
                line[:start] + value.ljust(field.length) + line[start + field.length :]
            )
        if is_gtr:
            row.update(
                tipo_registro=line[:2],
                referencia_envio=line[2:12],
                entidad_declarante=line[12:16],
                registro=line[19:],
            )
        else:
            row.update(tipo_registro=line[:5], registro=line[5:])
        return row

    return replace
