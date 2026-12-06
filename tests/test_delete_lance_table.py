import unittest
from unittest.mock import patch

from commons.lance.delete_table import (
    build_parser,
    delete_lance_table,
)


class DeleteLanceTableTests(unittest.TestCase):
    @patch("commons.lance.delete_table.build_catalog")
    def test_drops_the_requested_catalog_table(self, build_catalog):
        result = delete_lance_table("aggregated_risk", "curated")

        catalog = build_catalog.return_value
        request = catalog.drop_table.call_args.args[0]
        self.assertEqual(request.id, ["curated", "aggregated_risk"])
        self.assertIs(result, catalog.drop_table.return_value)

    def test_parser_requires_a_table_and_defaults_namespace(self):
        args = build_parser().parse_args(["aggregated_risk"])

        self.assertEqual(args.table, "aggregated_risk")
        self.assertEqual(args.namespace, "curated")


if __name__ == "__main__":
    unittest.main()
