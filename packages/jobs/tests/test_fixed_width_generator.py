import unittest
from typing import cast
from unittest.mock import ANY, Mock, patch

from commons.datamodel.definitions import DomainValue, FileField
from datamodel.modules.registry import get_module_definition
from jobs.data_generator import generate_fixed_width_file
from jobs.data_generator.fixed_width import _field_expression, _module_i_dataframe
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

_MODULE_I = get_module_definition("module_i")
_MODULE_A1 = get_module_definition("module_a1")
MODULE_I_DETAIL_RECORD_TYPES = _MODULE_I.detail_record_types
MODULE_I_FIELDS = _MODULE_I.fields


class FixedWidthGeneratorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("fixed-width-generator-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    def test_generates_ordered_fixed_width_records_with_spark(self):
        frame = _module_i_dataframe(
            self.spark,
            {record_type: 1 for record_type in MODULE_I_DETAIL_RECORD_TYPES},
            seed=1,
            entity="1234",
            file_date="20261226",
        )
        rows = frame.orderBy("sequence").collect()
        lines = [row.value for row in rows]

        self.assertEqual(
            [line[:5] for line in lines],
            ["DI000", "DI001", "DI002", "DI003", "ZI990"],
        )
        self.assertTrue(all(len(line) == 500 for line in lines))
        self.assertEqual(
            lines,
            [
                row.value
                for row in _module_i_dataframe(
                    self.spark,
                    {record_type: 1 for record_type in MODULE_I_DETAIL_RECORD_TYPES},
                    seed=1,
                    entity="1234",
                    file_date="20261226",
                )
                .orderBy("sequence")
                .collect()
            ],
        )

    def test_module_a1_generates_its_own_record_layout_and_content(self):
        a1_lines = [
            row.value
            for row in _module_i_dataframe(
                self.spark,
                {"21": 2},
                seed=1,
                entity="1234",
                file_date="20261226",
                module_definition=_MODULE_A1,
            )
            .orderBy("sequence")
            .collect()
        ]
        module_i_lines = [
            row.value
            for row in _module_i_dataframe(
                self.spark,
                {"DI001": 1, "DI002": 1, "DI003": 1},
                seed=1,
                entity="1234",
                file_date="20261226",
            )
            .orderBy("sequence")
            .collect()
        ]

        self.assertEqual([line[:2] for line in a1_lines], ["00", "21", "21", "80"])
        self.assertTrue(all(len(line) == 700 for line in a1_lines))
        self.assertEqual(a1_lines[1][26:37], "ES00000001V")
        self.assertEqual(a1_lines[2][26:37], "ES00000002V")
        self.assertEqual(
            [line[:5] for line in module_i_lines],
            ["DI000", "DI001", "DI002", "DI003", "ZI990"],
        )
        self.assertEqual(module_i_lines[2][77:88], "ES00000001V")
        self.assertEqual(module_i_lines[3][77:88], "ES00000001V")
        self.assertNotEqual(a1_lines, module_i_lines)

    def test_di000_uses_the_declared_fixed_entity_name(self):
        counts = {record_type: 0 for record_type in MODULE_I_DETAIL_RECORD_TYPES}

        row = (
            _module_i_dataframe(
                self.spark, counts, seed=1, entity="0049", file_date="20261226"
            )
            .orderBy("sequence")
            .first()
        )
        assert row is not None
        header = row.value

        name_field = next(
            field
            for field in MODULE_I_FIELDS
            if field.record_type == "DI000" and field.field_name == "nombre_entidad"
        )
        self.assertEqual(header[22:26], "0049")
        self.assertEqual(header[6:14], "20261226")
        self.assertEqual(header[14:16], "00")
        self.assertEqual(header[16:22], "202612")
        assert name_field.fixed_value is not None
        self.assertEqual(
            header[name_field.start_position - 1 : name_field.end_position],
            name_field.fixed_value.ljust(name_field.length),
        )

    def test_fixed_value_overrides_domain_and_domain_expression(self):
        field = FileField(
            record_type="DI001",
            field_number="6",
            field_name="codigo_operacion",
            field_format="X(10)",
            start_position=1,
            length=10,
            domain=(DomainValue(code="DOMAIN", description=""),),
            domain_expr="EMPTY",
            fixed_value="FIXED",
        )

        row = (
            self.spark.range(1)
            .select(
                _field_expression(
                    field,
                    field_index=0,
                    seed=1,
                    entity="1234",
                    operation_index=F.lit(0),
                ).alias("value")
            )
            .first()
        )
        assert row is not None
        value = row.value

        self.assertEqual(value, "FIXED     ")

    def test_empty_domain_expression_generates_spaces_matching_field_length(self):
        field = FileField(
            record_type="21",
            field_number="5",
            field_name="blank_field",
            field_format="X(04)",
            start_position=1,
            length=4,
            domain_expr="EMPTY",
        )

        row = (
            self.spark.range(1)
            .select(_field_expression(field, 0, 1, "1234").alias("value"))
            .first()
        )
        assert row is not None
        value = row.value

        self.assertEqual(value, " " * field.length)

    def test_unspecified_string_uses_schema_field_name(self):
        field = FileField(
            record_type="DI001",
            field_number="99",
            field_name="campo_prueba",
            field_format="X(16)",
            start_position=1,
            length=16,
        )

        row = (
            self.spark.range(1)
            .select(_field_expression(field, 0, 1, "1234").alias("value"))
            .first()
        )
        assert row is not None
        value = row.value

        self.assertEqual(value, field.field_name[: field.length].ljust(field.length))

    def test_record_type_and_entity_values_are_schema_driven(self):
        record_type_field = FileField(
            record_type="AB123",
            field_number="1",
            field_name="unrelated_name",
            field_format="X(05)",
            start_position=1,
            length=5,
            value_from="record_type",
        )
        entity_field = FileField(
            record_type="AB123",
            field_number="2",
            field_name="another_unrelated_name",
            field_format="X(04)",
            start_position=6,
            length=4,
            value_from="entity",
        )

        values = (
            self.spark.range(1)
            .select(
                _field_expression(record_type_field, 0, 1, "1234").alias(
                    "record_type"
                ),
                _field_expression(entity_field, 1, 1, "1234").alias("entity"),
            )
            .first()
        )
        assert values is not None

        self.assertEqual(values.record_type, "AB123")
        self.assertEqual(values.entity, "1234")

    def test_declared_domains_and_numeric_fields_are_formatted(self):
        counts = {record_type: 0 for record_type in MODULE_I_DETAIL_RECORD_TYPES}
        counts.update({"DI001": 1, "DI002": 1, "DI003": 1})
        rows = _module_i_dataframe(
            self.spark, counts, seed=11, entity="1234", file_date="20261226"
        ).collect()

        for row in rows:
            line = row.value
            record_type = line[:5]
            if record_type not in {"DI001", "DI002", "DI003"}:
                continue
            for field in MODULE_I_FIELDS:
                if field.record_type != record_type:
                    continue
                value = line[field.start_position - 1 : field.end_position]
                with self.subTest(record_type=record_type, field=field.field_name):
                    if field.domain:
                        self.assertIn(
                            value.strip(),
                            tuple(domain_value.code for domain_value in field.domain),
                        )
                    elif field.domain_expr == "EMPTY":
                        self.assertEqual(value, " " * field.length)
                    elif field.domain_expr:
                        regex = (
                            "^(?:"
                            + "|".join(
                                pattern.strip()
                                .replace("N", r"\d")
                                .replace("L", "[A-Z]")
                                for pattern in field.domain_expr.split("||")
                            )
                            + ")$"
                        )
                        self.assertRegex(value.strip(), regex)
                    elif field.field_format.startswith("9"):
                        self.assertRegex(value, r"^\d+$")

    def test_generated_numeric_values_stay_below_one_thousand(self):
        counts = {record_type: 0 for record_type in MODULE_I_DETAIL_RECORD_TYPES}
        counts.update({"DI001": 1, "DI002": 1, "DI003": 1})
        rows = _module_i_dataframe(
            self.spark, counts, seed=11, entity="1234", file_date="20261226"
        ).collect()

        for row in rows:
            record_type = row.value[:5]
            for field in MODULE_I_FIELDS:
                if (
                    field.record_type != record_type
                    or not field.field_format.startswith("9")
                    or field.domain
                    or field.domain_expr
                    or field.fixed_value is not None
                    or field.value_from is not None
                ):
                    continue
                value = row.value[field.start_position - 1 : field.end_position]
                with self.subTest(record_type=record_type, field=field.field_name):
                    self.assertLess(int(value), 1000)

    def test_risk_records_reuse_di001_operation_codes(self):
        counts = {
            "DI001": 3,
            "DI002": 3,
            "DI003": 3,
        }
        rows = (
            _module_i_dataframe(
                self.spark, counts, seed=11, entity="1234", file_date="20261226"
            )
            .orderBy("sequence")
            .collect()
        )
        operation_field = next(
            field
            for field in MODULE_I_FIELDS
            if field.record_type == "DI001" and field.field_name == "codigo_operacion"
        )

        codes_by_type = {
            record_type: [
                row.value[
                    operation_field.start_position - 1 : operation_field.end_position
                ]
                for row in rows
                if row.value.startswith(record_type)
            ]
            for record_type in ("DI001", "DI002", "DI003")
        }

        regex = (
            "^(?:"
            + "|".join(
                pattern.strip().replace("N", r"\d").replace("L", "[A-Z]")
                for pattern in operation_field.domain_expr.split("||")
            )
            + ")$"
        )
        for code in codes_by_type["DI001"]:
            with self.subTest(operation_code=code):
                self.assertRegex(code.strip(), regex)
        self.assertEqual(
            codes_by_type["DI001"],
            ["OP" + "0" * 57 + str(index) for index in range(1, 4)],
        )
        self.assertEqual(codes_by_type["DI002"], codes_by_type["DI001"])
        self.assertEqual(codes_by_type["DI003"], codes_by_type["DI002"])

    def test_risk_records_generate_reproducible_sequential_holders(self):
        holder_field = next(
            field
            for field in MODULE_I_FIELDS
            if field.field_name == "codigo_titular_riesgo"
        )

        def holder_values(seed):
            rows = (
                _module_i_dataframe(
                    self.spark,
                    {"DI001": 12, "DI002": 12, "DI003": 12},
                    seed=seed,
                    entity="1234",
                    file_date="20261226",
                )
                .orderBy("sequence")
                .collect()
            )
            return {
                record_type: [
                    row.value[
                        holder_field.start_position - 1 : holder_field.end_position
                    ].strip()
                    for row in rows
                    if row.value.startswith(record_type)
                ]
                for record_type in ("DI002", "DI003")
            }

        expected = [f"ES{index:08d}V" for index in range(1, 13)]
        holders = holder_values(seed=11)
        self.assertEqual(holders["DI002"], expected)
        self.assertEqual(holders["DI003"], expected)
        self.assertEqual(holder_values(seed=99), holders)

    def test_wrong_records_are_unmatched_for_each_detail_type(self):
        rows = (
            _module_i_dataframe(
                self.spark,
                {"DI001": 3, "DI002": 3, "DI003": 3},
                seed=11,
                entity="1234",
                wrong_records=1,
                file_date="20261226",
            )
            .orderBy("sequence")
            .collect()
        )
        operation_field = next(
            field
            for field in MODULE_I_FIELDS
            if field.record_type == "DI001" and field.field_name == "codigo_operacion"
        )

        codes_by_type = {
            record_type: [
                row.value[
                    operation_field.start_position - 1 : operation_field.end_position
                ].strip()
                for row in rows
                if row.value.startswith(record_type)
            ]
            for record_type in ("DI001", "DI002", "DI003")
        }

        self.assertEqual(len(codes_by_type["DI001"]), 3)
        self.assertEqual(len(codes_by_type["DI002"]), 3)
        self.assertEqual(len(codes_by_type["DI003"]), 3)
        self.assertEqual(codes_by_type["DI002"][:2], codes_by_type["DI001"][:2])
        self.assertEqual(codes_by_type["DI003"][:2], codes_by_type["DI001"][:2])
        self.assertNotIn(codes_by_type["DI001"][2], codes_by_type["DI002"])
        self.assertNotIn(codes_by_type["DI001"][2], codes_by_type["DI003"])
        self.assertNotIn(codes_by_type["DI002"][2], codes_by_type["DI001"])
        self.assertNotIn(codes_by_type["DI003"][2], codes_by_type["DI001"])

    def test_million_record_counts_use_a_compact_spark_range(self):
        counts = {
            "DI001": 1_000_000,
            "DI002": 1_000_000,
            "DI003": 1_000_000,
        }

        frame = _module_i_dataframe(
            self.spark, counts, seed=7, entity="1234", file_date="20261226"
        )

        self.assertEqual(frame.count(), 3_000_002)
        rows = frame.orderBy("sequence").limit(4).collect()
        self.assertEqual(
            [row.value[:5] for row in rows],
            ["DI000", "DI001", "DI001", "DI001"],
        )
        first_triplet = (
            frame.filter("sequence IN (1, 1000001, 2000001)")
            .orderBy("sequence")
            .collect()
        )
        operation_field = next(
            field
            for field in MODULE_I_FIELDS
            if field.record_type == "DI001" and field.field_name == "codigo_operacion"
        )
        self.assertEqual(
            [
                row.value[
                    operation_field.start_position - 1 : operation_field.end_position
                ]
                for row in first_triplet
            ],
            [
                first_triplet[0].value[
                    operation_field.start_position - 1 : operation_field.end_position
                ]
            ]
            * 3,
        )

    @patch("jobs.data_generator.fixed_width.required_env")
    @patch("jobs.data_generator.fixed_width._module_i_dataframe")
    @patch("jobs.data_generator.fixed_width._publish_named_file")
    def test_writes_a_single_ordered_staging_file(
        self, publish_named_file, module_i_dataframe, required_env
    ):
        required_env.return_value = "lakehouse"
        dataframe = Mock()
        module_i_dataframe.return_value = dataframe
        ordered = dataframe.orderBy.return_value
        coalesced = ordered.coalesce.return_value
        selected = coalesced.select.return_value
        writer = selected.write.mode.return_value

        destination = generate_fixed_width_file(
            "I",
            entity="1234",
            file_date="20261224",
            submission=7,
            risk_records=5,
            detail_counts={"DI001": 5},
            seed=1,
            spark=Mock(),
        )

        module_i_dataframe.assert_called_once()
        self.assertEqual(
            module_i_dataframe.call_args.args[1:],
            (
                {"DI001": 5, "DI002": 5, "DI003": 5},
                1,
                "1234",
                0,
            ),
        )
        self.assertEqual(
            module_i_dataframe.call_args.kwargs,
            {"file_date": "20261224", "module_definition": _MODULE_I},
        )
        dataframe.orderBy.assert_called_once_with("sequence")
        ordered.coalesce.assert_called_once_with(1)
        coalesced.select.assert_called_once_with("value")
        selected.write.mode.assert_called_once_with("overwrite")
        writer.text.assert_called_once_with(ANY)
        temporary_path = writer.text.call_args.args[0]
        self.assertRegex(
            temporary_path,
            r"^s3a://lakehouse/staging/input/20261224/"
            r"_spark_output_[0-9a-f]{16}$",
        )
        publish_named_file.assert_called_once_with(
            "lakehouse",
            temporary_path.removeprefix("s3a://lakehouse/"),
            "staging/input/20261224/E1234-MODULEi-S7.txt",
        )
        self.assertEqual(
            destination,
            "s3://lakehouse/staging/input/20261224/E1234-MODULEi-S7.txt",
        )

    @patch("jobs.data_generator.fixed_width.boto3.client")
    def test_publishes_spark_part_file_under_declared_filename(self, s3_client):
        client = s3_client.return_value
        client.get_paginator.return_value.paginate.return_value = [
            {
                "Contents": [
                    {
                        "Key": (
                            "staging/input/20261224/_spark_output_abc/"
                            "part-00000-xyz.txt"
                        )
                    },
                    {"Key": ("staging/input/20261224/_spark_output_abc/_SUCCESS")},
                ]
            }
        ]

        from jobs.data_generator.fixed_width import _publish_named_file

        _publish_named_file(
            "lakehouse",
            "staging/input/20261224/_spark_output_abc",
            "staging/input/20261224/E1234-MODULEi-S7.txt",
        )

        client.copy_object.assert_called_once_with(
            Bucket="lakehouse",
            CopySource={
                "Bucket": "lakehouse",
                "Key": ("staging/input/20261224/_spark_output_abc/part-00000-xyz.txt"),
            },
            Key="staging/input/20261224/E1234-MODULEi-S7.txt",
        )
        client.delete_objects.assert_called_once_with(
            Bucket="lakehouse",
            Delete={
                "Objects": [
                    {
                        "Key": (
                            "staging/input/20261224/_spark_output_abc/"
                            "part-00000-xyz.txt"
                        )
                    },
                    {"Key": ("staging/input/20261224/_spark_output_abc/_SUCCESS")},
                ]
            },
        )

    def test_rejects_invalid_detail_counts(self):
        with self.assertRaisesRegex(ValueError, "Unknown Module I detail"):
            generate_fixed_width_file(
                "I",
                entity="1234",
                file_date="20261224",
                detail_counts={"DI000": 1},
            )
        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            generate_fixed_width_file(
                "I",
                entity="1234",
                file_date="20261224",
                detail_counts={"DI001": -1},
            )

    def test_rejects_a_local_path_as_the_output_name(self):
        with self.assertRaisesRegex(ValueError, "must be a name"):
            generate_fixed_width_file(
                "/tmp/module-i",
                entity="1234",
                file_date="20261224",
                spark=Mock(),
            )

    def test_rejects_invalid_dates(self):
        for file_date in ("20260230", "2026-12-24", "2026122"):
            with (
                self.subTest(file_date=file_date),
                self.assertRaisesRegex(ValueError, "YYYYMMDD"),
            ):
                generate_fixed_width_file(
                    "I", entity="1234", file_date=file_date, spark=Mock()
                )

    def test_entity_is_written_to_di000_and_risk_count_is_shared(self):
        counts = {
            "DI001": 0,
            "DI002": 2,
            "DI003": 2,
        }
        rows = (
            _module_i_dataframe(
                self.spark, counts, seed=1, entity="AB12", file_date="20261226"
            )
            .orderBy("sequence")
            .collect()
        )

        self.assertEqual(rows[0].value[22:26], "AB12")
        self.assertEqual(
            [row.value[:5] for row in rows],
            ["DI000", "DI002", "DI002", "DI003", "DI003", "ZI990"],
        )

    def test_risk_records_sets_both_risk_detail_counts(self):
        from jobs.data_generator.fixed_width import _validated_detail_counts

        self.assertEqual(
            _validated_detail_counts({"DI001": 2}, risk_records=2),
            {"DI001": 2, "DI002": 2, "DI003": 2},
        )

    def test_default_counts_include_di001_and_both_risk_types(self):
        from jobs.data_generator.fixed_width import _validated_detail_counts

        self.assertEqual(
            _validated_detail_counts(None, risk_records=None),
            {"DI001": 1, "DI002": 1, "DI003": 1},
        )
        self.assertEqual(
            _validated_detail_counts(None, risk_records=4),
            {"DI001": 4, "DI002": 4, "DI003": 4},
        )

    def test_generic_module_default_and_explicit_detail_counts(self):
        from jobs.data_generator.fixed_width import _validated_detail_counts

        self.assertEqual(
            _validated_detail_counts(
                None, risk_records=None, module_definition=_MODULE_A1
            ),
            {"21": 1},
        )
        self.assertEqual(
            _validated_detail_counts(
                None, risk_records=3, module_definition=_MODULE_A1
            ),
            {"21": 3},
        )
        self.assertEqual(
            _validated_detail_counts(
                {"21": 2}, risk_records=None, module_definition=_MODULE_A1
            ),
            {"21": 2},
        )

    def test_wrong_records_add_to_each_detail_type(self):
        from jobs.data_generator.fixed_width import _validated_detail_counts

        self.assertEqual(
            _validated_detail_counts(None, risk_records=2, wrong_records=1),
            {"DI001": 3, "DI002": 3, "DI003": 3},
        )

    def test_wrong_records_must_be_a_non_negative_integer(self):
        from jobs.data_generator.fixed_width import _validated_detail_counts

        for wrong_records in (-1, True, 1.5):
            with (
                self.subTest(wrong_records=wrong_records),
                self.assertRaisesRegex(ValueError, "wrong_records"),
            ):
                _validated_detail_counts(
                    None, risk_records=1, wrong_records=cast(int, wrong_records)
                )

    def test_risk_records_require_matching_explicit_di001_count(self):
        from jobs.data_generator.fixed_width import _validated_detail_counts

        with self.assertRaisesRegex(ValueError, "DI001 count must match risk_records"):
            _validated_detail_counts({"DI001": 1}, risk_records=2)

    def test_rejects_separate_risk_record_counts(self):
        with self.assertRaisesRegex(ValueError, "risk_records"):
            generate_fixed_width_file(
                "I",
                entity="1234",
                file_date="20261224",
                detail_counts={"DI002": 1},
            )


if __name__ == "__main__":
    unittest.main()
