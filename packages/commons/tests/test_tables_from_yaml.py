import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from commons.datamodel.definitions import DomainValue, FileField
from commons.datamodel.tables_from_yaml import (
    domain_expressions_from_yaml,
    file_fields_from_yaml,
    fixed_values_from_yaml,
    table_from_yaml,
    tables_from_yaml,
)
from commons.datamodel.types import array, decimal, int32, string, timestamp


class TablesFromYamlTests(unittest.TestCase):
    def test_resolves_named_domain_expressions(self):
        expressions = domain_expressions_from_yaml(
            """
domain_exprs:
  TITULAR_EXPR: "ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN"
"""
        )
        definition = table_from_yaml(
            """
name: example
columns:
  - {name: holder, type: string, domain_expr: TITULAR_EXPR}
""",
            domain_exprs=expressions,
        )

        self.assertEqual(
            definition.columns[0].domain_expr,
            "ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN",
        )

    def test_file_fields_resolve_named_domains_and_preserve_metadata(self):
        values = (DomainValue("001", "First value"),)
        expressions = """
domain_exprs:
  OPERATION_EXPR: "OPN{59}"
fixed_values:
  RESERVED: ' {11}'
"""
        fields = file_fields_from_yaml(
            """
imports: [example]
fields:
  - {record: A0001, number: '1.1', name: code, format: X(03), start: 1, length: 3, domain: EXAMPLE_VALUES}
  - {record: A0001, number: '1.2', name: external_code, format: X(02), start: 4, length: 2, domain_ref: ISO_3166_1_ALPHA_2}
  - {record: A0001, number: '2', name: period, format: 9(06), start: 6, length: 6, domain_expr: "N{6}", fixed_value: '202601'}
  - {record: A0001, number: '3', name: reserved, format: X(11), start: 12, length: 11, domain_expr: EMPTY}
""",
            domain_options={"example": {"EXAMPLE_VALUES": values}},
            domain_exprs=domain_expressions_from_yaml(expressions),
            fixed_values=fixed_values_from_yaml(expressions),
        )

        self.assertEqual(
            fields,
            (
                FileField(
                    record_type="A0001",
                    field_number="1.1",
                    field_name="code",
                    field_format="X(03)",
                    start_position=1,
                    length=3,
                    domain=values,
                ),
                FileField(
                    record_type="A0001",
                    field_number="1.2",
                    field_name="external_code",
                    field_format="X(02)",
                    start_position=4,
                    length=2,
                    domain_ref="ISO_3166_1_ALPHA_2",
                ),
                FileField(
                    record_type="A0001",
                    field_number="2",
                    field_name="period",
                    field_format="9(06)",
                    start_position=6,
                    length=6,
                    domain_expr="NNNNNN",
                    fixed_value="202601",
                ),
                FileField(
                    record_type="A0001",
                    field_number="3",
                    field_name="reserved",
                    field_format="X(11)",
                    start_position=12,
                    length=11,
                    domain_expr="EMPTY",
                ),
            ),
        )
        self.assertIs(fields[0].domain, values)
        self.assertEqual(fields[2].end_position, 11)

    def test_file_fields_reject_unknown_domains_and_unexpected_schema_fields(self):
        for source, message in (
            (
                "fields: [{record: A, number: '1', name: code, format: X(03), start: 1, length: 3, domain: MISSING}]",
                "Unknown domain: 'MISSING'",
            ),
            (
                "fields: [{record: A, number: '1', name: code, format: X(03), start: 1, length: 3, domain_ref: []}]",
                "File field domain_ref must be a non-empty string",
            ),
            ("fields: []\nunexpected: true", "Unexpected file schema fields"),
        ):
            with (
                self.subTest(source=source),
                self.assertRaisesRegex(ValueError, message),
            ):
                file_fields_from_yaml(source)

    def test_file_fields_parse_dynamic_value_sources(self):
        fields = file_fields_from_yaml(
            """
fields:
  - {record: A0001, number: '1', name: date, format: 9(08), start: 1, length: 8, value_from: file_date}
  - {record: A0001, number: '2', name: period, format: 9(06), start: 9, length: 6, value_from: file_year_month}
"""
        )

        self.assertEqual(
            tuple(field.value_from for field in fields),
            ("file_date", "file_year_month"),
        )

    def test_file_fields_reject_invalid_or_conflicting_value_sources(self):
        for source, message in (
            (
                "fields: [{record: A, number: '1', name: date, format: 9(08), start: 1, length: 8, value_from: unknown}]",
                "File field value_from must be",
            ),
            (
                "fields: [{record: A, number: '1', name: date, format: 9(08), start: 1, length: 8, value_from: file_date, fixed_value: '20260101'}]",
                "cannot define both value_from and fixed_value",
            ),
        ):
            with (
                self.subTest(source=source),
                self.assertRaisesRegex(ValueError, message),
            ):
                file_fields_from_yaml(source)

    def test_preserves_table_and_column_metadata(self):
        definition = table_from_yaml(
            """
name: example
description: Example table.
business_key: [holder, fproceso]
partition_columns: [fproceso]
records_per_business_key: 6
columns:
  - {name: holder, type: string, length: 11, domain_expr: ESNNNNNNNNL}
  - {name: fproceso, type: int32, description: Reporting period., min_value: 201001, max_value: 209912, domain_ref: REPORTING_PERIODS}
  - {name: event_time, type: {kind: timestamp, unit: us, timezone: UTC}}
  - {name: failures, type: {kind: array, element_type: string}, nullable: true}
"""
        )

        self.assertEqual(definition.name, "example")
        self.assertEqual(definition.description, "Example table.")
        self.assertEqual(definition.business_key, ("holder", "fproceso"))
        self.assertEqual(definition.partition_columns, ("fproceso",))
        self.assertEqual(definition.records_per_business_key, 6)
        self.assertEqual(definition.format, "iceberg")
        self.assertEqual(
            [column.name for column in definition.columns],
            ["holder", "fproceso", "event_time", "failures"],
        )
        self.assertEqual(definition.columns[0].length, 11)
        self.assertEqual(definition.columns[0].domain_expr, "ESNNNNNNNNL")
        self.assertEqual(definition.columns[1].dtype, int32())
        self.assertEqual(definition.columns[1].desc, "Reporting period.")
        self.assertEqual(definition.columns[1].min_value, 201001)
        self.assertEqual(definition.columns[1].max_value, 209912)
        self.assertEqual(definition.columns[1].domain_ref, "REPORTING_PERIODS")
        self.assertEqual(definition.columns[2].dtype, timestamp("us", timezone="UTC"))
        self.assertEqual(definition.columns[3].dtype, array(string()))
        self.assertTrue(definition.columns[3].nullable)

    def test_resolves_domains_without_copying_shared_values(self):
        values = (DomainValue("001", "First value"),)
        definition = table_from_yaml(
            """
name: example
columns:
  - {name: code, type: string, domain: EXAMPLE_VALUES}
""",
            domains={"EXAMPLE_VALUES": values},
        )

        self.assertIs(definition.columns[0].domain, values)
        self.assertEqual(definition.columns[0].codes, ("001",))

    def test_table_columns_reject_invalid_domain_references(self):
        for value in ([], "  "):
            with (
                self.subTest(value=value),
                self.assertRaisesRegex(
                    ValueError, "Column domain_ref must be a non-empty string"
                ),
            ):
                table_from_yaml(
                    f"""
name: example
columns:
  - {{name: code, type: string, domain_ref: {value!r}}}
"""
                )

    def test_preserves_relationships_and_join_field_pairs(self):
        definition = table_from_yaml(
            """
name: source
columns:
  - {name: entity, type: string}
  - {name: source_id, type: string}
relationships:
  - id: target_relation
    attribution: holder
    targets:
      - {table: target, join_fields: [entity, [source_id, target_id]], join_type: inner}
"""
        )

        relationship = definition.relationships[0]
        self.assertEqual(relationship.id, "target_relation")
        self.assertEqual(relationship.attribution, "holder")
        self.assertEqual(relationship.targets[0].table, "target")
        self.assertEqual(relationship.targets[0].join_type, "inner")
        self.assertEqual(
            relationship.targets[0].join_fields,
            ("entity", ("source_id", "target_id")),
        )

    def test_supports_nested_array_and_parameterized_types(self):
        definition = table_from_yaml(
            """
name: example
columns:
  - {name: amounts, type: {kind: array, element_type: {kind: decimal, precision: 12, scale: 2}}}
"""
        )

        self.assertEqual(definition.columns[0].dtype, array(decimal(12, 2)))

    def test_rejects_unknown_domains_and_inline_values(self):
        for domain, message in (
            ("MISSING", "Unknown domain: 'MISSING'"),
            ("[{code: A, description: Example}]", "domain name, not inline values"),
        ):
            with (
                self.subTest(domain=domain),
                self.assertRaisesRegex(ValueError, message),
            ):
                table_from_yaml(
                    f"name: example\ncolumns: [{{name: code, type: string, domain: {domain}}}]"
                )

    def test_rejects_invalid_schema_shapes_and_fields(self):
        for source, message in (
            ("[]", "Table schema must be a mapping"),
            ("name: example\ncolumns: {}", "Columns must be a list"),
            ("name: example\ncolumns: []\nunexpected: true", "unexpected"),
            ("name: example\nname: other\ncolumns: []", "Duplicate YAML mapping keys"),
            (
                "name: example\ncolumns: [{name: id, type: unknown}]",
                "Unsupported data type",
            ),
            (
                "name: example\ncolumns: [{name: id, type: {kind: unknown}}]",
                "Unsupported data type kind",
            ),
            (
                "name: example\ncolumns: [{name: id, type: string, unexpected: true}]",
                "unexpected",
            ),
            (
                "name: example\ncolumns: [{name: id, type: string}, {name: id, type: string}]",
                "Duplicate column names",
            ),
            (
                "name: example\ncolumns: []\nbusiness_key: [missing]",
                "Unknown business key columns",
            ),
            (
                "name: example\ncolumns: []\npartition_columns: [missing]",
                "Unknown partition columns",
            ),
            (
                "name: example\ncolumns: [{name: period, type: int32, min_value: 10, max_value: 1}]",
                "min_value cannot be greater",
            ),
        ):
            with (
                self.subTest(source=source),
                self.assertRaisesRegex(ValueError, message),
            ):
                table_from_yaml(source)

    def test_rejects_python_yaml_tags(self):
        with self.assertRaisesRegex(ValueError, "could not determine a constructor"):
            table_from_yaml("!!python/name:builtins.str")

    def test_discovers_yaml_files_recursively_in_stable_order(self):
        with TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            (root / "raw").mkdir()
            (root / "raw" / "b.yml").write_text("name: second\ncolumns: []\n")
            (root / "a.yml").write_text("name: first\ncolumns: []\n")
            (root / "ignored.py").write_text("raise RuntimeError('Do not import')")

            definitions = tables_from_yaml(root)

        self.assertEqual([table.name for table in definitions], ["first", "second"])

    def test_rejects_duplicate_table_names_across_directories(self):
        with TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            (root / "raw").mkdir()
            (root / "a.yml").write_text("name: duplicate\ncolumns: []\n")
            (root / "raw" / "b.yml").write_text("name: duplicate\ncolumns: []\n")

            with self.assertRaisesRegex(
                ValueError, "Duplicate table definition: duplicate"
            ):
                tables_from_yaml(root)

    def test_invalid_file_error_identifies_the_schema(self):
        with TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            (root / "invalid.yml").write_text("name: example\ncolumns: invalid\n")

            with self.assertRaisesRegex(
                ValueError, r"invalid\.yml: .*Columns must be a list"
            ):
                tables_from_yaml(root)


if __name__ == "__main__":
    unittest.main()
