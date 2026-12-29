import shutil
from unittest.mock import patch

import pytest
from datamodel.files import get_file_definition
from datamodel.modules.registry import get_module_definition
from jobs.etls.collect import (
    _default_output_path,
    _source_for_date,
    collect,
)

MODULES = [("CRG", "module_i"), ("GTR", "module_a1")]
FILE_DATE = "20261224"


@pytest.mark.parametrize(("application", "module_name"), MODULES)
def test_prepares_declarations_from_module_fixtures(
    spark,
    fixtures_root,
    read_fixture,
    assert_frames_equal,
    tmp_path,
    application,
    module_name,
):
    module = get_module_definition(module_name)
    output = tmp_path / "declaraciones.parquet"
    expected_root = f"tmp/{FILE_DATE}/{application}/{module.display_name}"

    # Running twice also checks overwrite behavior without touching the fixtures.
    for _ in range(2):
        result = collect(
            str(fixtures_root / "modules" / application / FILE_DATE / "E*-*.dat"),
            module_definition=module,
            file_date=FILE_DATE,
            output_path=str(output),
            spark=spark,
        )

        assert result == str(output)
        assert_frames_equal(
            spark.read.parquet(result),
            read_fixture(f"{expected_root}/declaraciones.csv"),
        )
        assert_frames_equal(
            spark.read.parquet(str(tmp_path / "declaraciones_invalidas.parquet")),
            read_fixture(f"{expected_root}/declaraciones_invalidas.csv"),
        )
        assert not (tmp_path / "declarationes_validas.parquet").exists()


@pytest.mark.parametrize(("application", "module_name"), MODULES)
def test_filters_source_files_by_date_module_and_filename(
    spark,
    fixtures_root,
    read_fixture,
    assert_frames_equal,
    tmp_path,
    application,
    module_name,
):
    module = get_module_definition(module_name)
    for source in (fixtures_root / "modules").glob(f"*/{FILE_DATE}/E*-*.dat"):
        # Only the module code is case-insensitive in the filename contract.
        destination = (
            tmp_path
            / FILE_DATE
            / (
                source.name.replace("MODULEI", "MODULEi").replace(
                    "MODULEA1", "MODULEa1"
                )
            )
        )
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, destination)
        previous_day = tmp_path / "20261223" / source.name
        previous_day.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, previous_day)
    (tmp_path / FILE_DATE / "notes.dat").write_text("not a module", encoding="utf-8")
    output = tmp_path / "output" / "declaraciones.parquet"

    collect(
        str(tmp_path / "*" / "*.dat"),
        module_definition=module,
        file_date=FILE_DATE,
        output_path=str(output),
        spark=spark,
    )

    expected_root = f"tmp/{FILE_DATE}/{application}/{module.display_name}"
    assert_frames_equal(
        spark.read.parquet(str(output)),
        read_fixture(f"{expected_root}/declaraciones.csv"),
    )
    assert_frames_equal(
        spark.read.parquet(str(output.parent / "declaraciones_invalidas.parquet")),
        read_fixture(f"{expected_root}/declaraciones_invalidas.csv"),
    )


@pytest.mark.parametrize(("application", "module_name"), MODULES)
def test_rejects_unordered_fixture_declarations(
    spark,
    fixtures_root,
    read_fixture,
    assert_frames_equal,
    tmp_path,
    application,
    module_name,
):
    module = get_module_definition(module_name)
    sources = sorted(
        (fixtures_root / "modules" / application / FILE_DATE).glob("E*-*.dat")
    )
    source = sources[0]
    lines = source.read_text(encoding="utf-8").splitlines()
    if application == "CRG":
        first = next(i for i, line in enumerate(lines) if line.startswith("DI001"))
        second = next(i for i, line in enumerate(lines) if line.startswith("DI002"))
    else:
        first, second = len(lines) - 2, len(lines) - 1
    lines[first], lines[second] = lines[second], lines[first]
    changed_source = tmp_path / FILE_DATE / source.name
    changed_source.parent.mkdir()
    changed_source.write_text("\n".join(lines) + "\n", encoding="utf-8")
    for other_source in sources[1:]:
        shutil.copyfile(other_source, changed_source.parent / other_source.name)
    output = tmp_path / "output" / "declaraciones.parquet"

    collect(
        str(tmp_path),
        module_definition=module,
        file_date=FILE_DATE,
        output_path=str(output),
        spark=spark,
    )

    invalid = spark.read.parquet(str(output.parent / "declaraciones_invalidas.parquet"))
    schema = read_fixture(
        f"tmp/{FILE_DATE}/{application}/{module.display_name}/declaraciones_invalidas.csv"
    ).schema
    presenter = source.name[1:].split("-", 1)[0]
    expected_declarations = read_fixture(
        f"tmp/{FILE_DATE}/{application}/{module.display_name}/declaraciones.csv"
    )
    module_code = expected_declarations.select("modulo").first()["modulo"]
    expected = spark.createDataFrame([(presenter, module_code)], schema)
    assert_frames_equal(invalid, expected)
    assert spark.read.parquet(str(output)).count() == sum(
        len(source.read_text(encoding="utf-8").splitlines()) for source in sources
    )


@pytest.mark.parametrize(("application", "module_name"), MODULES)
def test_default_destination_uses_application_and_module_layout(
    spark,
    fixtures_root,
    read_fixture,
    assert_frames_equal,
    tmp_path,
    application,
    module_name,
):
    module = get_module_definition(module_name)
    definition = get_file_definition(application.lower(), "declaraciones.parquet")
    relative_output = (
        f"tmp/{FILE_DATE}/{application}/{module.display_name}/declaraciones.parquet"
    )
    output = tmp_path / relative_output

    with patch(
        "jobs.etls.collect._default_output_path", return_value=str(output)
    ) as default_output:
        result = collect(
            str(fixtures_root / "modules" / application / FILE_DATE / "E*-*.dat"),
            module_definition=module,
            file_date=FILE_DATE,
            spark=spark,
        )

    default_output.assert_called_once_with(FILE_DATE, definition, module)
    assert result == str(output)
    assert (output / "_SUCCESS").exists()
    assert_frames_equal(
        spark.read.parquet(result),
        read_fixture(relative_output.replace(".parquet", ".csv")),
    )
    with patch.dict("os.environ", {"ICEBERG_CATALOG_BUCKET": "test-bucket"}):
        assert _default_output_path(FILE_DATE, definition, module) == (
            f"s3a://test-bucket/staging/temp/{FILE_DATE}/"
            f"{application}/{module.display_name}/declaraciones.parquet"
        )


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("s3://lakehouse/staging/input/", "s3://lakehouse/staging/input/20260910"),
        (
            "s3://lakehouse/staging/input/20260910/",
            "s3://lakehouse/staging/input/20260910/",
        ),
        ("/tmp/input/*/*.dat", "/tmp/input/*/*.dat"),
    ],
)
def test_date_narrows_source_prefix_but_preserves_explicit_globs(source, expected):
    assert _source_for_date(source, "20260910") == expected


@pytest.mark.parametrize(("application", "module_name"), MODULES)
def test_raises_when_no_sources_match(spark, tmp_path, application, module_name):
    source = tmp_path / FILE_DATE
    source.mkdir()
    (source / "notes.dat").write_text("not a declaration", encoding="utf-8")

    with pytest.raises(FileNotFoundError, match="No source files match"):
        collect(
            str(tmp_path),
            module_definition=get_module_definition(module_name),
            file_date=FILE_DATE,
            output_path=str(tmp_path / "output.parquet"),
            spark=spark,
        )
