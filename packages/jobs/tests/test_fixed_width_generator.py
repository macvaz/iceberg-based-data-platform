import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from jobs.data_generator import (
    generate_fixed_width_file,
    upload_fixed_width_file_to_staging,
)


class FixedWidthGeneratorTests(unittest.TestCase):
    def test_generates_500_character_records_in_file_order(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "module-i.txt"

            count = generate_fixed_width_file(path, seed=1)
            lines = path.read_text(encoding="ascii").splitlines()

        self.assertEqual(count, 6)
        self.assertEqual(
            [line[:5] for line in lines],
            ["DI000", "DIB01", "DI001", "DI002", "DI003", "ZI990"],
        )
        self.assertTrue(all(len(line) == 500 for line in lines))

    def test_detail_counts_control_record_composition(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "module-i.txt"

            count = generate_fixed_width_file(
                path, detail_counts={"DI001": 2, "DI003": 1}, seed=5
            )
            lines = path.read_text(encoding="ascii").splitlines()

        self.assertEqual(count, 5)
        self.assertEqual(
            [line[:5] for line in lines],
            ["DI000", "DI001", "DI001", "DI003", "ZI990"],
        )
        self.assertTrue(all(len(line) == 500 for line in lines))

    def test_rejects_invalid_detail_counts(self):
        with self.assertRaisesRegex(ValueError, "Unknown Module I detail"):
            generate_fixed_width_file("unused.txt", detail_counts={"DI000": 1})
        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            generate_fixed_width_file("unused.txt", detail_counts={"DI001": -1})

    @patch("jobs.data_generator.fixed_width.get_s3_storage_options")
    @patch("jobs.data_generator.fixed_width.boto3.client")
    def test_uploads_file_to_configured_staging_prefix(
        self, make_client, get_storage_options
    ):
        s3_client = make_client.return_value
        get_storage_options.return_value = {
            "endpoint": "http://127.0.0.1:8333",
            "aws_access_key_id": "access-key",
            "aws_secret_access_key": "secret-key",
            "region": "us-east-1",
            "allow_http": "true",
        }
        source = Path("/tmp/module-i.txt")
        with patch.dict("os.environ", {"ICEBERG_CATALOG_BUCKET": "lakehouse"}):
            destination = upload_fixed_width_file_to_staging(source)

        make_client.assert_called_once_with(
            "s3",
            endpoint_url="http://127.0.0.1:8333",
            aws_access_key_id="access-key",
            aws_secret_access_key="secret-key",
            region_name="us-east-1",
        )
        s3_client.upload_file.assert_called_once_with(
            "/tmp/module-i.txt", "lakehouse", "staging/module-i.txt"
        )
        self.assertEqual(destination, "s3://lakehouse/staging/module-i.txt")


if __name__ == "__main__":
    unittest.main()
