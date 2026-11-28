"""Tests for selecting and copying compatible completed upstream layers."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hm_medallion_pipeline import HMMedallionPipeline
from hm_reuse import _candidate, _keys, run_with_reuse


class ReuseTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="hm-reuse-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def pipeline(self, name):
        return HMMedallionPipeline(".", str(self.root / name), batch_id=name)

    def completed_run(self, name, bronze="b1", silver="s1"):
        root = self.root / name
        root.mkdir()
        (root / "_run.lock").touch()
        (root / "_ingestion_config.json").write_text("{}")
        (root / "raw").mkdir()
        for table in ("transactions", "articles", "customers"):
            directory = root / "bronze" / table / "source_version=abc"
            directory.mkdir(parents=True)
            (directory / "_SUCCESS").touch()
        for table in ("master_transactions", "rejected_transactions"):
            directory = root / "silver" / table
            directory.mkdir(parents=True)
            (directory / "_SUCCESS").touch()
        (root / "quality").mkdir()
        quality = f"quality/{name}.json"
        (root / quality).write_text(json.dumps({"quality_passed": True, "batch_id": name}))
        (root / "_READY.json").write_text(json.dumps({"quality_report": quality}))
        (root / "_reuse.json").write_text(json.dumps({
            "version": 1, "bronze_key": bronze, "silver_key": silver, "quality_report": quality,
        }))
        return root

    def test_selects_silver_reuse_and_preserves_quality_provenance(self):
        previous = self.completed_run("old")
        pipeline = self.pipeline("new")
        with patch("hm_reuse._keys", return_value=("b1", "s1")), patch.object(pipeline, "run") as run:
            run_with_reuse(pipeline)
            run.call_args.kwargs["on_success"]()
        self.assertEqual(run.call_args.kwargs["stages"], ("gold",))
        self.assertEqual(run.call_args.kwargs["quality_report"], "quality/old.json")
        self.assertEqual(json.loads((pipeline.output_dir / "quality/old.json").read_text())["batch_id"], "old")
        self.assertTrue((previous / "silver/master_transactions/_SUCCESS").is_file())
        self.assertTrue((pipeline.output_dir / "silver/master_transactions/_SUCCESS").is_file())
        metadata = json.loads((pipeline.output_dir / "_reuse.json").read_text())
        self.assertEqual(metadata["reused_from"], str(previous))
        self.assertEqual(metadata["stages_run"], ["gold"])

    def test_reuses_only_bronze_when_silver_code_changes(self):
        self.completed_run("old")
        pipeline = self.pipeline("new")
        with patch("hm_reuse._keys", return_value=("b1", "s2")), patch.object(pipeline, "run") as run:
            run_with_reuse(pipeline)
        self.assertEqual(run.call_args.kwargs["stages"], ("silver", "gold"))
        self.assertEqual(run.call_args.kwargs["quality_report"], "quality/new.json")
        self.assertFalse((pipeline.output_dir / "silver").exists())
        self.assertTrue((pipeline.output_dir / "bronze/transactions").exists())

    def test_new_source_or_bronze_code_rebuilds_everything(self):
        self.completed_run("old")
        pipeline = self.pipeline("new")
        with patch("hm_reuse._keys", return_value=("b2", "s2")), patch.object(pipeline, "run") as run:
            run_with_reuse(pipeline)
        self.assertEqual(run.call_args.kwargs["stages"], ("bronze", "silver", "gold"))

    def test_incomplete_or_failed_candidate_is_not_reused(self):
        candidate = self.completed_run("old")
        (candidate / "quality/old.json").write_text('{"quality_passed": false}')
        self.assertIsNone(_candidate(candidate, "b1", "s1"))
        (candidate / "quality/old.json").write_text('{"quality_passed": true}')
        (candidate / "silver/master_transactions/_SUCCESS").unlink()
        self.assertIsNone(_candidate(candidate, "b1", "s1"))
        (candidate / "_READY.json").unlink()
        self.assertIsNone(_candidate(candidate, "b1", "s1"))

    def test_keys_change_with_input_and_sample_limit(self):
        source = self.root / "source"
        source.mkdir()
        for name in ("transactions_train", "articles", "customers"):
            (source / f"{name}.csv").write_text(name)
        pipeline = HMMedallionPipeline(str(source), str(self.root / "out"), limit_rows=10)
        original = _keys(pipeline)
        pipeline.limit_rows = 20
        self.assertNotEqual(original, _keys(pipeline))
        pipeline.limit_rows = 10
        (source / "customers.csv").write_text("changed")
        self.assertNotEqual(original, _keys(pipeline))

    def test_code_changes_invalidate_the_correct_layers(self):
        source = self.root / "source"
        source.mkdir()
        for name in ("transactions_train", "articles", "customers"):
            (source / f"{name}.csv").write_text(name)
        code = self.root / "code"
        code.mkdir()
        for name in ("hm_common.py", "hm_bronze.py", "hm_medallion_pipeline.py",
                     "hm_reuse.py", "run_pipeline.py", "hm_silver.py"):
            (code / name).write_text(name)
        pipeline = HMMedallionPipeline(str(source), str(self.root / "out"))
        with patch("hm_reuse.CODE_DIR", code):
            bronze, silver = _keys(pipeline)
            (code / "hm_silver.py").write_text("changed")
            bronze2, silver2 = _keys(pipeline)
            self.assertEqual(bronze, bronze2)
            self.assertNotEqual(silver, silver2)
            (code / "hm_bronze.py").write_text("changed")
            bronze3, silver3 = _keys(pipeline)
            self.assertNotEqual(bronze2, bronze3)
            self.assertNotEqual(silver2, silver3)

    def test_existing_destination_rejected_and_changed_input_blocks_metadata(self):
        pipeline = self.pipeline("old")
        pipeline.output_dir.mkdir()
        with self.assertRaises(FileExistsError):
            run_with_reuse(pipeline)
        pipeline = self.pipeline("new")
        with patch("hm_reuse._keys", side_effect=[("b1", "s1"), ("b2", "s2")]), patch.object(pipeline, "run") as run:
            run_with_reuse(pipeline)
            with self.assertRaisesRegex(RuntimeError, "changed during the run"):
                run.call_args.kwargs["on_success"]()


if __name__ == "__main__":
    unittest.main()
