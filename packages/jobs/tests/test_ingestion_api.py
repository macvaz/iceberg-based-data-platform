import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from datamodel.modules.registry import get_module_definition
from jobs.etls.ingestion import _load_ingestor, ingest


class IngestApiTests(unittest.TestCase):
    @patch("jobs.etls.ingestors.ingest_crg_module.ingest_module")
    def test_dispatches_to_crg_ingestor(self, ingestor):
        ingestor.return_value = {"DI001": 2}
        module_definition = get_module_definition("module_i")
        result = ingest(
            "input/module_i.txt",
            module_definition,
            namespace="landing",
            mode="overwrite",
        )

        self.assertEqual(result, {"DI001": 2})
        ingestor.assert_called_once_with(
            "input/module_i.txt",
            module_definition,
            namespace="landing",
            mode="overwrite",
            spark=None,
            catalog=None,
            file_date=None,
        )

    @patch("jobs.etls.ingestion.import_module")
    def test_resolves_gtr_ingestor_from_application(self, import_module):
        ingestor = Mock()
        import_module.return_value = SimpleNamespace(ingest_module=ingestor)

        result = _load_ingestor(get_module_definition("module_a1"))

        self.assertIs(result, ingestor)
        import_module.assert_called_once_with(
            "jobs.etls.ingestors.ingest_gtr_module"
        )
