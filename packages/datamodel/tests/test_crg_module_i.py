import unittest
from collections import defaultdict

from commons.datamodel.pic import mainframe_type_to_data_type
from commons.datamodel.tables_from_file import tables_from_file
from datamodel.defaults import IDENTIFICADOR_TITULAR
from datamodel.modules.registry import get_module_definition
from datamodel.tables.registry import get_table_definition

MODULE_I_FIELDS = get_module_definition("module_i").fields


class FileDefinitionTests(unittest.TestCase):
    def test_tables_are_generated_from_the_module_file_fields(self):
        tables = tables_from_file(
            MODULE_I_FIELDS,
            table_description_prefix="CRG Module I",
            record_type_descriptions={
                "DI000": "Declaration header.",
                "DIB01": "Risk deletion.",
                "DI001": (
                    "Credit entities operating under free provision of services."
                ),
                "DI002": "Direct risks.",
                "DI003": "Indirect risks.",
                "ZI990": "Completion notification.",
            },
        )
        tables_by_name = {table.name: table for table in tables}

        self.assertEqual(len(tables_by_name), 6)
        for record_type in {field.record_type for field in MODULE_I_FIELDS}:
            table = tables_by_name[record_type]
            fields = [
                field for field in MODULE_I_FIELDS if field.record_type == record_type
            ]

            self.assertEqual(
                [column.name for column in table.columns],
                [field.field_name for field in fields],
            )
            self.assertEqual(
                [column.dtype for column in table.columns],
                [mainframe_type_to_data_type(field.field_format) for field in fields],
            )
            self.assertEqual(
                [column.length for column in table.columns],
                [field.length for field in fields],
            )

    def test_metadata_covers_the_requested_records(self):
        self.assertEqual(
            {field.record_type for field in MODULE_I_FIELDS},
            {"DI000", "DIB01", "DI001", "DI002", "DI003", "ZI990"},
        )

    def test_file_field_domains_match_detailed_risk_domains(self):
        definition = get_table_definition("operaciones_titular")
        table_columns = {column.name: column for column in definition.columns}
        risk_fields = [
            field
            for field in MODULE_I_FIELDS
            if field.record_type in {"DI002", "DI003"}
        ]
        domain_fields = [field for field in risk_fields if field.domain]
        expression_fields = [
            field
            for field in risk_fields
            if field.domain_expr and field.field_name != "codigo_operacion"
        ]
        operation_fields = [
            field for field in risk_fields if field.field_name == "codigo_operacion"
        ]

        self.assertTrue(domain_fields)
        self.assertTrue(
            any(not field.domain and not field.domain_expr for field in risk_fields)
        )
        for field in domain_fields:
            with self.subTest(field=field.field_name):
                self.assertIn(
                    field.domain, [column.domain for column in table_columns.values()]
                )
        self.assertEqual(len(expression_fields), 2)
        self.assertTrue(
            all(
                field.domain_expr == table_columns[IDENTIFICADOR_TITULAR].domain_expr
                for field in expression_fields
            )
        )
        self.assertEqual(len(operation_fields), 2)
        self.assertTrue(
            all(
                field.domain_expr
                == next(
                    candidate.domain_expr
                    for candidate in MODULE_I_FIELDS
                    if candidate.record_type == "DI001"
                    and candidate.field_name == "codigo_operacion"
                )
                for field in operation_fields
            )
        )
        operation_code_fields = [
            field for field in MODULE_I_FIELDS if field.field_name == "codigo_operacion"
        ]
        self.assertTrue(
            all(field.domain_expr == "OP" + "N" * 58 for field in operation_code_fields)
        )

    def test_direct_and_indirect_risks_default_to_declaration_type_d(self):
        declaration_fields = [
            field
            for field in MODULE_I_FIELDS
            if field.record_type in {"DI002", "DI003"}
            and field.field_name == "tipo_declaracion"
        ]

        self.assertEqual(len(declaration_fields), 2)
        self.assertTrue(all(field.fixed_value == "D" for field in declaration_fields))

    def test_di003_reserved_field_resolves_its_named_fixed_value(self):
        reserved_field = next(
            field
            for field in MODULE_I_FIELDS
            if field.record_type == "DI003" and field.field_name == "reservado_corr"
        )

        self.assertEqual(reserved_field.fixed_value, " " * 11)

    def test_each_record_has_contiguous_fields_through_character_500(self):
        fields_by_record = defaultdict(list)
        for field in MODULE_I_FIELDS:
            fields_by_record[field.record_type].append(field)

        self.assertEqual(len(fields_by_record), 6)
        for record_type, fields in fields_by_record.items():
            fields.sort(key=lambda field: field.start_position)
            expected_start = 1
            for field in fields:
                self.assertEqual(
                    field.start_position,
                    expected_start,
                    f"{record_type} has a gap or overlap before {field.field_number}",
                )
                expected_start = field.end_position + 1
            self.assertEqual(expected_start, 501, f"{record_type} is not 500 chars")


if __name__ == "__main__":
    unittest.main()
