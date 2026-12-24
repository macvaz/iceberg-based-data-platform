import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from jobs.etls.commons.source_discovery import discover_source_files


class SourceDiscoveryTests(unittest.TestCase):
    def test_discovers_local_files_recursively_in_sorted_order(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "entity-b").mkdir()
            (root / "entity-a").mkdir()
            (root / "entity-b" / "second.txt").touch()
            (root / "entity-a" / "first.txt").touch()
            (root / "entity-a" / "_SUCCESS").touch()
            (root / "entity-a" / ".first.txt.crc").touch()

            self.assertEqual(
                discover_source_files(directory),
                sorted(
                    [
                        str(root / "entity-a" / "first.txt"),
                        str(root / "entity-b" / "second.txt"),
                    ]
                ),
            )

    def test_filters_local_files_to_date_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            matching = root / "entidad" / "0049" / "modulo" / "i" / "20261224"
            other_date = root / "entidad" / "0049" / "modulo" / "i" / "20261223"
            matching.mkdir(parents=True)
            other_date.mkdir(parents=True)
            (matching / "part-000.txt").touch()
            (other_date / "part-000.txt").touch()
            (root / "20261224.txt").touch()

            self.assertEqual(
                discover_source_files(directory, file_date="20261224"),
                [str(matching / "part-000.txt")],
            )

    def test_date_filter_requires_a_valid_calendar_date(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            self.assertRaisesRegex(ValueError, "valid date in YYYYMMDD"),
        ):
            discover_source_files(directory, file_date="20260230")

    @patch("jobs.etls.commons.source_discovery.boto3.client")
    def test_discovers_s3_entities_and_modules_recursively(self, make_client):
        paginator = Mock()
        paginator.paginate.return_value = [
            {
                "Contents": [
                    {"Key": "staging/input/entidad/2100/modulo/i/b.txt"},
                    {"Key": "staging/input/entidad/0049/modulo/i/a.txt"},
                    {"Key": "staging/input/entidad/0049/modulo/i/_SUCCESS"},
                    {"Key": "staging/input/entidad/0049/modulo/i/.a.txt.crc"},
                    {"Key": "staging/input/entidad/0049/modulo/ii/c.txt"},
                    {"Key": "staging/input/entidad/0049/modulo/i/"},
                ]
            }
        ]
        make_client.return_value.get_paginator.return_value = paginator
        make_client.return_value.head_object.side_effect = Exception("not called")

        self.assertEqual(
            discover_source_files("s3://lakehouse/staging/input/"),
            [
                "s3://lakehouse/staging/input/entidad/0049/modulo/i/a.txt",
                "s3://lakehouse/staging/input/entidad/0049/modulo/ii/c.txt",
                "s3://lakehouse/staging/input/entidad/2100/modulo/i/b.txt",
            ],
        )
        paginator.paginate.assert_called_once_with(
            Bucket="lakehouse", Prefix="staging/input"
        )

    @patch("jobs.etls.commons.source_discovery.boto3.client")
    def test_filters_s3_files_to_date_directory(self, make_client):
        paginator = make_client.return_value.get_paginator.return_value
        paginator.paginate.return_value = [
            {
                "Contents": [
                    {
                        "Key": (
                            "staging/input/entidad/0049/modulo/i/"
                            "20261224/part-000.txt"
                        )
                    },
                    {
                        "Key": (
                            "staging/input/entidad/0049/modulo/i/"
                            "20261223/part-000.txt"
                        )
                    },
                ]
            }
        ]

        self.assertEqual(
            discover_source_files(
                "s3://lakehouse/staging/input/", file_date="20261224"
            ),
            [
                (
                    "s3://lakehouse/staging/input/entidad/0049/modulo/i/"
                    "20261224/part-000.txt"
                )
            ],
        )

    @patch("jobs.etls.commons.source_discovery.boto3.client")
    def test_preserves_direct_s3_object_source(self, make_client):
        paginator = make_client.return_value.get_paginator.return_value
        paginator.paginate.return_value = [
            {"Contents": [{"Key": "path/module_i.txt"}]}
        ]

        self.assertEqual(
            discover_source_files("s3://lakehouse/path/module_i.txt"),
            ["s3://lakehouse/path/module_i.txt"],
        )
        paginator.paginate.assert_called_once_with(
            Bucket="lakehouse", Prefix="path/module_i.txt"
        )


if __name__ == "__main__":
    unittest.main()
