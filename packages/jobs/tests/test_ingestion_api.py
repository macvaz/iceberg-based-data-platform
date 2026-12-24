import unittest
from dataclasses import replace
from unittest.mock import patch

from datamodel.modules.registry import get_module_definition
from jobs.etls.ingestion import ingest


class IngestApiTests(unittest.TestCase):
    @patch("jobs.etls.ingestors.module_i.ingest_module_i")
    def test_dispatches_to_adapter_declared_by_module_definition(self, adapter):
        adapter.return_value = {"DI001": 2}
        module_definition = get_module_definition("module_i")
        result = ingest(
            "input/module_i.txt",
            module_definition,
            namespace="landing",
            mode="overwrite",
        )

        self.assertEqual(result, {"DI001": 2})
        adapter.assert_called_once_with(
            "input/module_i.txt",
            module_definition,
            namespace="landing",
            mode="overwrite",
            spark=None,
            catalog=None,
            file_date=None,
        )

    def test_missing_ingestor_path_has_clear_error(self):
        module_definition = replace(
            get_module_definition("module_i"), ingestor_path=None
        )
        with self.assertRaisesRegex(ValueError, "no ingestor_path configured"):
            ingest("input/file.txt", module_definition)
