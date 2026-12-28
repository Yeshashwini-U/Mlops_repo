"""Verify monthly batch discovery for Media Bronze ingestion.

Purpose
    Check that standard filenames supply the batch key and that other CSV
    filenames take their batch key from the dates inside the file.

Input
    In-memory file entries and temporary Windows-1252 CSV files.
"""

import csv
import hashlib
import tempfile
import unittest
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from pyspark.sql import SparkSession

from media.src.bronze import run_ingestion as ingestion
from media.src.bronze.incremental_handler import BatchState

from media.src.bronze.file_handler import (
    destination_for,
    discover_files,
    infer_batch_from_content,
)
from media.src.bronze.run_ingestion import DEFAULT_CONFIG, load_config

SOURCE_IDS = ("meta", "pinterest", "google_ads", "flyers", "radio", "tv")

META_PATTERN = r"Meta_(?P<batch>[0-9]{4}_(?:0[1-9]|1[0-2]))\.csv"


def entry(name: str, size: int = 10) -> SimpleNamespace:
    """Build a minimal file listing entry."""
    return SimpleNamespace(
        name=name,
        path=f"source/{name}",
        size=size,
        isDir=lambda: False,
    )


class DiscoverFilesTest(unittest.TestCase):
    def test_standard_filename_is_checked_against_content(self) -> None:
        files = discover_files(
            [entry("Meta_2023_07.csv")],
            META_PATTERN,
            lambda _: "2023_07",
        )

        self.assertEqual(list(files), ["2023_07"])
        self.assertFalse(files["2023_07"].inferred)

    def test_standard_filename_content_mismatch_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError, "Filename/content batch mismatch"
        ):
            discover_files(
                [entry("Meta_2023_10.csv")],
                META_PATTERN,
                lambda _: "2023_11",
            )

    def test_invalid_inferred_month_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "Invalid reporting month"):
            discover_files(
                [entry("export.csv")],
                META_PATTERN,
                lambda _: "2023_13",
            )

    def test_other_filename_uses_inferred_batch(self) -> None:
        config, _ = load_config(DEFAULT_CONFIG, "meta")

        files = discover_files(
            [entry("july export.csv")],
            config["file_pattern"],
            lambda _: "2023_07",
        )

        self.assertEqual(files["2023_07"].name, "july export.csv")
        self.assertEqual(
            destination_for(config, "bronze", "2023_07"),
            "bronze/Meta_2023_07.csv",
        )

    def test_inferred_batch_cannot_duplicate_a_month(self) -> None:
        with self.assertRaisesRegex(ValueError, "Multiple source files"):
            discover_files(
                [entry("Meta_2023_07.csv"), entry("export.csv")],
                META_PATTERN,
                lambda _: "2023_07",
            )

    def test_empty_file_is_rejected_before_inference(self) -> None:
        def infer_batch(_):
            raise AssertionError("Content inference should not run")

        with self.assertRaisesRegex(ValueError, "Empty source file"):
            discover_files([entry("export.csv", 0)], META_PATTERN, infer_batch)

    def test_two_inferred_files_cannot_share_a_month(self) -> None:
        with self.assertRaisesRegex(ValueError, "a.csv, source/b.csv"):
            discover_files(
                [entry("a.csv"), entry("b.csv")],
                META_PATTERN,
                lambda _: "2023_07",
            )

    def test_other_filename_is_rejected_without_inference(self) -> None:
        with self.assertRaisesRegex(ValueError, "Unexpected source filename"):
            discover_files([entry("export.csv")], META_PATTERN)


class InferBatchFromContentTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("Media Bronze batch inference tests")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

    def write_fixture(self, source_id: str, dates: list[str]) -> str:
        """Write one CSV with a row for each supplied date."""
        module = import_module(
            f"media.src.silver.media_transformation.{source_id}"
        )
        columns = getattr(module, f"{source_id.upper()}_COLUMNS")
        date_index = next(
            index for index, name in enumerate(columns) if name.endswith("_date")
        )
        source = self.folder / "export.csv"

        with source.open("w", encoding="windows-1252", newline="") as csv_file:
            writer = csv.writer(csv_file)
            writer.writerow(columns)
            for number, value in enumerate(dates):
                values = ["1"] * len(columns)
                values[0] = str(number)
                values[date_index] = value
                writer.writerow(values)

        return str(source)

    def test_infers_month_for_every_platform(self) -> None:
        for source_id in SOURCE_IDS:
            with self.subTest(source=source_id):
                path = self.write_fixture(source_id, ["2023-07-01", "31-07-2023"])

                self.assertEqual(
                    infer_batch_from_content(self.spark, source_id, path),
                    "2023_07",
                )

    def test_ignores_dates_silver_would_quarantine(self) -> None:
        path = self.write_fixture(
            "meta", ["2023-07-13", "", "n/a", "not a date", "1999-01-01"]
        )

        self.assertEqual(
            infer_batch_from_content(self.spark, "meta", path), "2023_07"
        )

    def test_rejects_files_outside_configured_fiscal_years(self) -> None:
        path = self.write_fixture("meta", ["2030-02-10"])

        with self.assertRaisesRegex(ValueError, "outside the configured fiscal"):
            infer_batch_from_content(self.spark, "meta", path)

    def test_fiscal_boundary_month_uses_in_range_dates(self) -> None:
        # Fiscal year 2024 starts on 2023-05-07.
        path = self.write_fixture("meta", ["2023-05-01", "2023-05-07"])

        self.assertEqual(
            infer_batch_from_content(self.spark, "meta", path), "2023_05"
        )

    def test_matches_silver_date_parsing(self) -> None:
        from media.src.silver.common.common_cleaning import read_media_csv
        from media.src.silver.media_transformation.meta import (
            META_COLUMNS,
            clean_meta,
        )

        campaigns = self.spark.createDataFrame(
            [("CMP001", "Deals")], "campaign_id string, campaign_name string"
        )
        banners = self.spark.createDataFrame(
            [("Ontario", "ON", "Sobeys")],
            "Province string, Province_Code string, Banner string",
        )
        cases = {
            "Nov 4, 2023": "2023_11",
            "03/04/2024": "2024_04",
        }

        for value, expected in cases.items():
            with self.subTest(value=value):
                source = self.folder / "parity.csv"
                with source.open("w", encoding="windows-1252", newline="") as f:
                    writer = csv.writer(f)
                    writer.writerow(META_COLUMNS)
                    writer.writerow(
                        ["1", "CMP001", "Deals", value, "Ontario", "10.00",
                         "Sobeys", "CAD"]
                    )

                raw = read_media_csv(
                    self.spark, str(source), META_COLUMNS, platform="Meta"
                )
                policy = "spark.sql.legacy.timeParserPolicy"
                self.spark.conf.set(policy, "CORRECTED")
                try:
                    silver, _ = clean_meta(raw, campaigns, banners)
                    rows = silver.select("spend_date").collect()
                finally:
                    self.spark.conf.unset(policy)

                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0].spend_date.strftime("%Y_%m"), expected)
                self.assertEqual(
                    infer_batch_from_content(self.spark, "meta", str(source)),
                    expected,
                )

    def test_accepts_configured_date_formats(self) -> None:
        path = self.write_fixture("meta", [
            "2023-07-13", "13-07-2023", "13-Jul-23", "3-Jul-2023",
            "Jul 4, 2023", "7/25/2023", "03/07/2023", " 2023-07-05 ",
        ])

        self.assertEqual(
            infer_batch_from_content(self.spark, "meta", path), "2023_07"
        )

    def test_restores_time_parser_policy(self) -> None:
        policy = "spark.sql.legacy.timeParserPolicy"
        before = self.spark.conf.get(policy, None)
        path = self.write_fixture("meta", ["2023-07-13"])

        infer_batch_from_content(self.spark, "meta", path)

        self.assertEqual(self.spark.conf.get(policy, None), before)

    def test_rejects_header_only_csv(self) -> None:
        path = self.write_fixture("meta", [])

        with self.assertRaisesRegex(ValueError, "No parseable dates"):
            infer_batch_from_content(self.spark, "meta", path)

    def test_rejects_malformed_headers(self) -> None:
        source = Path(self.write_fixture("meta", ["2023-07-13"]))
        lines = source.read_text(encoding="windows-1252").splitlines()
        columns = lines[0].split(",")
        headers = {
            "reordered": ",".join(reversed(columns)),
            "duplicate": ",".join([columns[0], columns[0], *columns[2:]]),
            "missing": ",".join(columns[:-1]),
            "blank": "",
        }

        for label, header in headers.items():
            with self.subTest(header=label):
                source.write_text(f"{header}\n{lines[1]}\n", encoding="windows-1252")
                with self.assertRaisesRegex(ValueError, "Unexpected Meta CSV header"):
                    infer_batch_from_content(self.spark, "meta", str(source))

    def test_rejects_unreadable_paths(self) -> None:
        for path in (
            "abfss://c@a.dfs.core.windows.net/meta/meta[1].csv",
            "abfss://c@a.dfs.core.windows.net/meta/{old}/export.csv",
            "abfss://c@a.dfs.core.windows.net/meta/_export.csv",
            "abfss://c@a.dfs.core.windows.net/meta/.export.csv",
        ):
            with self.subTest(path=path):
                with self.assertRaises(ValueError):
                    infer_batch_from_content(self.spark, "meta", path)

    def test_rejects_unknown_source(self) -> None:
        path = self.write_fixture("meta", ["2023-07-13"])

        with self.assertRaisesRegex(ValueError, "Cannot infer batch"):
            infer_batch_from_content(self.spark, "unknown", path)

    def test_rejects_files_spanning_multiple_months(self) -> None:
        path = self.write_fixture("meta", ["2023-07-31", "2023-08-01"])

        with self.assertRaisesRegex(ValueError, "multiple months"):
            infer_batch_from_content(self.spark, "meta", path)

    def test_rejects_files_without_parseable_dates(self) -> None:
        path = self.write_fixture("meta", ["", "unknown"])

        with self.assertRaisesRegex(ValueError, "No parseable dates"):
            infer_batch_from_content(self.spark, "meta", path)

    def test_rejects_another_platforms_file(self) -> None:
        path = self.write_fixture("tv", ["2023-07-13"])

        with self.assertRaisesRegex(ValueError, "Unexpected Meta CSV header"):
            infer_batch_from_content(self.spark, "meta", path)


class FakeFs:
    """Minimal in-memory stand-in for dbutils.fs."""

    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = dict(files)

    def ls(self, directory: str):
        prefix = directory.rstrip("/") + "/"
        names = [
            path[len(prefix):] for path in self.files
            if path.startswith(prefix) and "/" not in path[len(prefix):]
        ]
        if not names and not any(path.startswith(prefix) for path in self.files):
            raise FileNotFoundError(directory)
        return [
            SimpleNamespace(
                name=name,
                path=prefix + name,
                size=len(self.files[prefix + name]),
                isDir=lambda: False,
            )
            for name in names
        ]

    def mkdirs(self, _directory: str) -> bool:
        return True

    def cp(self, source: str, destination: str) -> bool:
        self.files[destination] = self.files[source]
        return True

    def rm(self, path: str) -> bool:
        return self.files.pop(path, None) is not None

    def hash(self, path: str) -> str:
        return hashlib.sha256(self.files[path]).hexdigest()


class InferredIngestionTest(unittest.TestCase):
    ROOT = "abfss://media@account.dfs.core.windows.net"
    SOURCE = f"{ROOT}/landing/meta/export.csv"
    BRONZE = f"{ROOT}/bronze_preview/meta/Meta_2023_07.csv"

    def setUp(self) -> None:
        self.fs = FakeFs({self.SOURCE: b"2023_07|original"})
        self.state: dict[str, BatchState] = {}
        self.spark = mock.Mock()
        self.spark.catalog.tableExists.return_value = False
        self.args = ingestion.parse_arguments([
            "--source", "meta",
            "--media-source-path", f"{self.ROOT}/landing",
            "--bronze-adls-path", f"{self.ROOT}/bronze_preview",
            "--catalog", "cat",
            "--state-table", "cat.ctl.media_ingestion_state_preview",
            "--apply",
        ])

        def infer(_spark, _source, path):
            return self.fs.files[path].decode().split("|")[0]

        def write(_spark, _table, _source, batch, src, dst, checksum, status, _msg=""):
            self.state[batch] = BatchState(src, dst, checksum, status, "PENDING")

        patches = {
            "infer_batch_from_content": mock.Mock(side_effect=infer),
            "read_state": lambda *_: dict(self.state),
            "write_state": write,
            "create_state_table": lambda *_: None,
            "register_external_csv": lambda *_: None,
        }
        for name, value in patches.items():
            patcher = mock.patch.object(ingestion, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def run_ingestion(self, hash_file=None):
        return ingestion.run_ingestion(
            self.spark, self.fs, self.args, hash_file or self.fs.hash
        )

    def test_publishes_normalized_name_and_keeps_lineage(self) -> None:
        counts = self.run_ingestion()

        self.assertEqual(counts["ingested"], 1)
        self.assertEqual(self.fs.files[self.BRONZE], self.fs.files[self.SOURCE])
        state = self.state["2023_07"]
        self.assertEqual(state.source_file, self.SOURCE)
        self.assertEqual(state.bronze_file, self.BRONZE)
        self.assertEqual(state.checksum, self.fs.hash(self.SOURCE))
        self.assertEqual(state.bronze_status, "SUCCESS")

    def test_rerun_is_idempotent(self) -> None:
        self.run_ingestion()
        before = dict(self.state)

        counts = self.run_ingestion()

        self.assertEqual(counts["skipped"], 1)
        self.assertEqual(self.state, before)

    def test_retry_after_failure_republishes_verified_file(self) -> None:
        with mock.patch.object(
            ingestion, "verified_copy", side_effect=RuntimeError("copy failed")
        ):
            with self.assertRaises(RuntimeError):
                self.run_ingestion()
        self.assertEqual(self.state["2023_07"].bronze_status, "FAILED")

        counts = self.run_ingestion()

        self.assertEqual(counts["ingested"], 1)
        self.assertEqual(self.state["2023_07"].bronze_status, "SUCCESS")
        self.assertEqual(
            self.state["2023_07"].checksum, self.fs.hash(self.BRONZE)
        )

    def test_rejects_file_changed_after_inference(self) -> None:
        def changing_hash(path):
            self.fs.files[path] = b"2023_08|changed"
            return self.fs.hash(path)

        with self.assertRaisesRegex(RuntimeError, "2023_07"):
            self.run_ingestion(changing_hash)

        self.assertNotIn(self.BRONZE, self.fs.files)
        self.assertEqual(self.state, {})
