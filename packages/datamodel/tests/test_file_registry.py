import unittest

from datamodel.files import get_file_definition, list_file_definitions


class FileRegistryTests(unittest.TestCase):
    def test_loads_declarations_definition(self):
        definition = get_file_definition("declaraciones.parquet")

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
                ("registro", "line", 6, 495),
            ],
        )
        self.assertIs(list_file_definitions()[0], definition)
        self.assertEqual(
            [item.name for item in list_file_definitions()],
            ["declaraciones.parquet", "declarationes_validas.parquet"],
        )

    def test_loads_valid_declarations_definition(self):
        definition = get_file_definition("declarationes_validas.parquet")

        self.assertEqual(definition.format, "parquet")
        self.assertEqual(
            [(field.name, field.source, field.capture) for field in definition.fields],
            [
                ("codigo_entidad", "header", "codigo_entidad"),
                ("fproceso", "header", "proceso"),
                ("modulo", "column", "modulo"),
                ("fecha_envio", "column", "fecha_envio"),
                ("presentadora", "column", "presentadora"),
                ("tipo_registro", "column", "tipo_registro"),
                ("registro", "column", "registro"),
            ],
        )


if __name__ == "__main__":
    unittest.main()
