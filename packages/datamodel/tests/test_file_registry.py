import unittest

from datamodel.files import get_file_definition, list_file_definitions


class FileRegistryTests(unittest.TestCase):
    def test_loads_declarations_definition(self):
        definition = get_file_definition("crg", "declaraciones.parquet")

        self.assertEqual(definition.format, "parquet")
        self.assertEqual(
            [field.name for field in definition.fields],
            [
                "presentadora",
                "modulo",
                "fecha_envio",
                "envio",
                "orden_linea",
                "tipo_registro",
                "registro",
            ],
        )
        self.assertEqual(
            [(field.name, field.source, field.capture) for field in definition.fields[:4]],
            [
                ("presentadora", "path", "entity"),
                ("modulo", "path", "module"),
                ("fecha_envio", "path", "date"),
                ("envio", "path", "submission"),
            ],
        )
        self.assertEqual(
            [
                (field.name, field.source, field.start, field.length)
                for field in definition.fields[4:]
            ],
            [
                ("orden_linea", "line_number", None, None),
                ("tipo_registro", "line", 1, 5),
                ("registro", "line", 6, 695),
            ],
        )
        self.assertIs(list_file_definitions("crg")[0], definition)
        self.assertEqual(
            [item.name for item in list_file_definitions("crg")],
            [
                "declaraciones.parquet",
                "declaraciones_invalidas.parquet",
                "validaciones_modulos.parquet",
            ],
        )

    def test_loads_declaraciones_invalidas_definition(self):
        definition = get_file_definition("crg", "declaraciones_invalidas.parquet")

        self.assertEqual(
            [(field.name, field.source, field.capture) for field in definition.fields],
            [
                ("entity", "column", "presentadora"),
                ("module", "column", "modulo"),
            ],
        )

    def test_loads_module_validation_definition(self):
        definition = get_file_definition("crg", "validaciones_modulos.parquet")

        self.assertEqual(definition.format, "parquet")
        self.assertEqual(
            [(field.name, field.source, field.capture) for field in definition.fields],
            [
                ("fproceso", "column", "fproceso"),
                ("entidad", "column", "entidad"),
                ("codigo_operacion", "column", "codigo_operacion"),
                ("codigo_titular", "column", "codigo_titular"),
                (
                    "validaciones_incumplidas",
                    "column",
                    "validaciones_incumplidas",
                ),
            ],
        )

    def test_loads_gtr_declarations_with_requested_record_fields(self):
        definition = get_file_definition("gtr", "declaraciones.parquet")

        self.assertEqual(definition.application, "gtr")
        self.assertEqual(
            [field.name for field in definition.fields],
            [
                "presentadora",
                "modulo",
                "fecha_envio",
                "envio",
                "orden_linea",
                "tipo_registro",
                "referencia_envio",
                "entidad_declarante",
                "fecha_proceso",
                "codigo_persona_cip",
                "registro",
            ],
        )
        self.assertEqual(
            [
                (field.name, field.format, field.start, field.length)
                for field in definition.fields[5:]
            ],
            [
                ("tipo_registro", "9(02)", 1, 2),
                ("referencia_envio", "X(10)", 3, 10),
                ("entidad_declarante", "X(06)", 13, 6),
                ("fecha_proceso", "X(06)", 20, 6),
                ("codigo_persona_cip", "X(11)", 27, 11),
                ("registro", None, 39, 663),
            ],
        )
        self.assertEqual(
            next(
                field.domain_expr
                for field in definition.fields
                if field.name == "codigo_persona_cip"
            ),
            "TITULAR_EXPR",
        )
        self.assertEqual(
            [item.name for item in list_file_definitions("gtr")],
            ["declaraciones.parquet"],
        )

if __name__ == "__main__":
    unittest.main()
