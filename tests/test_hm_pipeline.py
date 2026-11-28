"""Small synthetic Spark tests; no Kaggle download is required."""

import csv
import json
import os
from datetime import date
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from hm_gold import _top_articles_by_age, _top_articles_by_age_and_audience, _top_seasonal_colours
from hm_reuse import run_with_reuse
from hm_medallion_pipeline import (
    ARTICLE_COLUMNS,
    CUSTOMER_COLUMNS,
    TRANSACTION_COLUMNS,
    HMMedallionPipeline,
    _read_as_strings,
    _source_fingerprint,
)


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("SPARK_SHUFFLE_PARTITIONS", "2")
        cls.bootstrap = HMMedallionPipeline(".", ".", master="local[1]")
        cls.spark = cls.bootstrap.create_spark_session()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="hm-regression-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.source = self.root / "source"
        self.source.mkdir()
        self.pipeline = HMMedallionPipeline(
            str(self.source), str(self.root / "output"), batch_id="regression", master="local[1]"
        )
        self.pipeline.spark = self.spark
        self.write("articles", ARTICLE_COLUMNS, [
            {"article_id": "1", "colour_group_name": "  ", "garment_group_name": " Tops ", "index_group_name": "Ladieswear"},
            {"article_id": "2"},
            {"article_id": "3", "index_group_name": "Menswear"},
        ])
        self.write("customers", CUSTOMER_COLUMNS, [
            {"customer_id": "c1", "age": "25", "club_member_status": " ACTIVE "},
            {"customer_id": "c2", "age": "NaN", "club_member_status": "PRE-CREATE"},
            {"customer_id": "c3", "age": "999", "club_member_status": "ACTIVE"},
        ])
        self.valid = [
            ["2020-01-01", "c1", "1", "1.5", "1"],
            ["2020-01-01", "c1", "1", "1.5", "1"],
            ["2020-01-02", "c2", "1", "2", "2"],
            ["2020-01-31", "c3", "1", "3", "1"],
            ["2020-01-31", "missing", "99", "4", "1"],
            ["2020-01-01", "c1", "3", "1", "1"],
        ]
        invalid = [
            ["bad-date", "c1", "1", "1", "1"],
            ["2020-01-31", "", "1", "1", "1"],
            ["2020-01-31", "c1", "-1", "1", "1"],
            ["2020-01-31", "c1", "1", "0", "1"],
            ["2020-01-31", "c1", "1", "NaN", "1"],
            ["2020-01-31", "c1", "1", "1", ""],
            ["2020-01-31", "c1", "1", "1", "bad"],
            ["2020-01-31", "c1", "1", "1", "3"],
        ]
        self.write_transactions(self.valid + invalid)

    def write(self, name, columns, rows):
        with (self.source / f"{name}.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)

    def write_transactions(self, rows):
        self.write("transactions_train", TRANSACTION_COLUMNS, [
            dict(zip(TRANSACTION_COLUMNS, row)) for row in rows
        ])

    def test_end_to_end_quality_and_gold(self):
        with patch.object(self.pipeline, "create_spark_session", return_value=self.spark), patch.object(self.spark, "stop"):
            self.pipeline.run()
        output = self.pipeline.output_dir
        silver = self.spark.read.parquet(str(output / "silver/master_transactions"))
        self.assertEqual(silver.count(), 6)  # Identical purchases are preserved.
        self.assertEqual(silver.filter("NOT customer_matched").count(), 1)
        self.assertEqual(silver.filter("NOT article_matched").count(), 1)
        self.assertEqual(silver.filter("customer_id IN ('c2', 'c3') AND age_group = 'UNKNOWN'").count(), 2)
        self.assertEqual(silver.filter("customer_id = 'c1' AND club_member_status = 'ACTIVE'").count(), 3)
        self.assertTrue({
            "batch_id",
            "source_file",
            "ingestion_timestamp",
            "transaction_year",
            "transaction_month",
            "season",
        } <= set(silver.columns))
        self.assertEqual(silver.filter("season != 'WINTER'").count(), 0)
        metrics = json.loads((output / "quality/regression.json").read_text())
        self.assertEqual(metrics["bronze_transactions"], 14)
        self.assertEqual(metrics["rejected_transactions"], 8)
        self.assertEqual(metrics["rejected_by_reason"], {
            "invalid_date": 1,
            "missing_customer_id": 1,
            "invalid_article_id": 1,
            "invalid_price": 2,
            "invalid_sales_channel_id": 3,
        })
        self.assertEqual(metrics["duplicate_transactions_removed"], 0)
        self.assertTrue(metrics["quality_passed"])
        rejected = self.spark.read.parquet(str(output / "silver/rejected_transactions"))
        self.assertEqual(rejected.filter("rejection_reason = 'invalid_sales_channel_id'").count(), 3)
        inventory = {
            row.article_id: row for row in self.spark.read.parquet(str(output / "gold/inventory_velocity")).collect()
        }
        self.assertEqual(inventory[1].total_units_sold, 4)
        self.assertEqual(inventory[1].recent_units_30d, 2)  # Jan 2 included; Jan 1 excluded.
        self.assertTrue(inventory[2].deadstock_last_30d)  # Never sold.
        self.assertTrue(inventory[3].deadstock_last_30d)  # Sold only before window.
        self.assertEqual(inventory[99].total_units_sold, 1)  # Unmatched article retained.
        daily = self.spark.read.parquet(str(output / "gold/daily_sales_demand"))
        self.assertEqual(sum(row.transaction_count for row in daily.collect()), 6)
        self.assertTrue("sales_channel_id" in daily.columns)
        engagement = self.spark.read.parquet(str(output / "gold/customer_engagement"))
        c1 = engagement.filter("customer_id = 'c1'").first()
        self.assertEqual(c1.purchase_count, 3)
        self.assertEqual(c1.distinct_articles, 2)
        self.assertEqual(c1.age_group, "20_29")
        preferences = self.spark.read.parquet(str(output / "gold/customer_segment_preferences"))
        top = preferences.filter(
            "age_group = '20_29' AND club_member_status = 'ACTIVE' AND preference_rank = 1"
        ).first()
        self.assertEqual(top.garment_group_name, "Tops")
        self.assertEqual(top.total_units, 2)
        age_articles = self.spark.read.parquet(str(output / "gold/top_articles_by_age_group"))
        age_top = age_articles.filter("age_group = '20_29' AND article_rank = 1").first()
        self.assertEqual((age_top.article_id, age_top.total_units_sold, age_top.sales_days), (1, 2, 1))
        self.assertIn("top_articles_by_age_group", json.loads((output / "_READY.json").read_text())["gold_tables"])
        audience_articles = self.spark.read.parquet(str(output / "gold/top_articles_by_age_and_audience"))
        age_audiences = {
            (row.index_group_name, row.article_id, row.total_units_sold, row.article_rank)
            for row in audience_articles.filter("age_group = '20_29'").collect()
        }
        self.assertEqual(age_audiences, {("Ladieswear", 1, 2, 1), ("Menswear", 3, 1, 1)})
        self.assertIn("top_articles_by_age_and_audience", json.loads((output / "_READY.json").read_text())["gold_tables"])
        seasonal = self.spark.read.parquet(str(output / "gold/seasonal_trend_performance"))
        self.assertEqual(seasonal.filter("season = 'WINTER'").first().transaction_year, 2020)
        colours = self.spark.read.parquet(str(output / "gold/top_seasonal_colours"))
        self.assertEqual(colours.count(), 0)  # Fixture articles have unknown colours.
        self.assertIn("top_seasonal_colours", json.loads((output / "_READY.json").read_text())["gold_tables"])
        demand = self.spark.read.parquet(str(output / "gold/product_demand_velocity"))
        demand_1 = demand.filter("article_id = 1").first()
        self.assertEqual(demand_1.recent_units_30d, 2)
        self.assertFalse(demand_1.no_recent_sales_30d)
        demand_2 = demand.filter("article_id = 2").first()
        self.assertTrue(demand_2.in_article_catalogue)
        self.assertEqual(demand_2.total_units_sold, 0)
        demand_99 = demand.filter("article_id = 99").first()
        self.assertFalse(demand_99.in_article_catalogue)
        self.assertTrue((output / "_READY.json").exists())
        for name in ("transactions", "articles", "customers"):
            original = self.source / ("transactions_train.csv" if name == "transactions" else f"{name}.csv")
            archived = next((output / "raw" / name).glob("*/*.csv"))
            self.assertEqual(original.read_bytes(), archived.read_bytes())
        # A failed rerun must revoke the previous readiness signal.
        with patch.object(self.pipeline, "create_spark_session", return_value=self.spark), patch.object(self.spark, "stop"), patch.object(self.pipeline, "build_gold", side_effect=ValueError("injected failure")):
            with self.assertRaisesRegex(ValueError, "injected failure"):
                self.pipeline.run()
        self.assertFalse((output / "_READY.json").exists())

    def test_top_articles_by_age_ranks_and_limits_each_group(self):
        rows = [
            ("20_29", article_id, f"Product {article_id}", "T-shirt", "Black",
             date(2020, 1, 1), f"c{article_id}", "ACTIVE")
            for article_id in range(1, 13)
        ]
        rows.extend([
            ("20_29", 1, "Product 1", "T-shirt", "Black", date(2020, 1, 2), "other", "PRE-CREATE"),
            ("UNKNOWN", 99, "Unknown product", "UNKNOWN", "UNKNOWN", date(2020, 1, 2), "missing", "UNKNOWN"),
        ])
        silver = self.spark.createDataFrame(rows, [
            "age_group", "article_id", "prod_name", "product_type_name",
            "colour_group_name", "transaction_date", "customer_id", "club_member_status",
        ])
        result = _top_articles_by_age(silver).collect()
        twenties = sorted((row for row in result if row.age_group == "20_29"), key=lambda row: row.article_rank)
        self.assertEqual([row.article_id for row in twenties], list(range(1, 11)))
        self.assertEqual((twenties[0].total_units_sold, twenties[0].unique_customers, twenties[0].sales_days), (2, 2, 2))
        self.assertEqual((twenties[0].prod_name, twenties[0].product_type_name, twenties[0].colour_group_name), ("Product 1", "T-shirt", "Black"))
        unknown = [row for row in result if row.age_group == "UNKNOWN"]
        self.assertEqual([(row.article_id, row.article_rank) for row in unknown], [(99, 1)])

    def test_top_articles_by_age_and_audience_are_separately_ranked(self):
        rows = [
            ("20_29", audience, article_id, f"Product {article_id}", "T-shirt", "Black",
             date(2020, 1, 1), f"c{article_id}")
            for audience, offset in (("Ladieswear", 0), ("Menswear", 100))
            for article_id in range(offset + 1, offset + 13)
        ]
        rows.extend([
            ("30_39", "Menswear", 101, "Product 101", "T-shirt", "Black", date(2020, 1, 1), "c1"),
            ("20_29", "Sport", 500, "Sport", "Top", "Black", date(2020, 1, 1), "c1"),
            ("UNKNOWN", "Ladieswear", 1, "Product 1", "T-shirt", "Black", date(2020, 1, 1), "c1"),
        ])
        silver = self.spark.createDataFrame(rows, [
            "age_group", "index_group_name", "article_id", "prod_name", "product_type_name",
            "colour_group_name", "transaction_date", "customer_id",
        ])
        result = _top_articles_by_age_and_audience(silver).collect()
        for audience, offset in (("Ladieswear", 0), ("Menswear", 100)):
            group = sorted(
                (r for r in result if r.age_group == "20_29" and r.index_group_name == audience),
                key=lambda r: r.article_rank,
            )
            self.assertEqual([r.article_id for r in group], list(range(offset + 1, offset + 11)))
            self.assertEqual([r.article_rank for r in group], list(range(1, 11)))
        self.assertEqual(
            {(r.age_group, r.index_group_name, r.article_id, r.article_rank)
             for r in result if r.age_group != "20_29"},
            {("30_39", "Menswear", 101, 1), ("UNKNOWN", "Ladieswear", 1, 1)},
        )
        self.assertNotIn("Sport", {r.index_group_name for r in result})

    def test_season_derivation_covers_all_month_boundaries(self):
        self.write_transactions([
            ["2020-12-31", "c1", "1", "1.0", "1"],
            ["2020-03-31", "c1", "1", "1.0", "1"],
            ["2020-06-30", "c1", "1", "1.0", "1"],
            ["2020-09-30", "c1", "1", "1.0", "1"],
        ])
        self.pipeline.ingest_bronze()
        silver = self.pipeline.build_silver()
        seasons = {
            row.transaction_month: row.season
            for row in silver.select("transaction_month", "season").distinct().collect()
        }
        self.assertEqual(seasons, {
            3: "SPRING",
            6: "SUMMER",
            9: "AUTUMN",
            12: "WINTER",
        })

    def test_top_seasonal_colours_sums_groups_and_ranks_separately(self):
        rows = [
            (2019, "SUMMER", "Tops", colour, count)
            for colour, count in (("Black", 6), ("Blue", 4), ("Green", 3),
                                  ("Red", 2), ("White", 1), ("Yellow", 1),
                                  ("UNKNOWN", 50))
        ]
        rows.extend([
            (2019, "SUMMER", "Trousers", "Blue", 3),
            (2019, "WINTER", "Tops", "Red", 2),
            (2020, "SUMMER", "Tops", "White", 1),
        ])
        seasonal = self.spark.createDataFrame(rows, [
            "transaction_year", "season", "garment_group_name",
            "colour_group_name", "transaction_count",
        ])
        result = _top_seasonal_colours(seasonal).collect()
        summer = sorted(
            (r for r in result if r.transaction_year == 2019 and r.season == "SUMMER"),
            key=lambda r: r.colour_rank,
        )
        self.assertEqual(
            [(r.colour_group_name, r.transaction_count) for r in summer],
            [("Blue", 7), ("Black", 6), ("Green", 3), ("Red", 2), ("White", 1)],
        )
        self.assertEqual(
            {(r.transaction_year, r.season, r.colour_group_name, r.colour_rank)
             for r in result if (r.transaction_year, r.season) != (2019, "SUMMER")},
            {(2019, "WINTER", "Red", 1), (2020, "SUMMER", "White", 1)},
        )

    def test_stages_run_independently(self):
        output = self.pipeline.output_dir
        with patch.object(self.pipeline, "create_spark_session", return_value=self.spark), patch.object(self.spark, "stop"):
            with self.assertRaisesRegex(FileNotFoundError, "run the silver stage first"):
                self.pipeline.run(stages=("gold",))
            self.pipeline.run(stages=("bronze",))
            self.assertFalse((output / "_READY.json").exists())
            with self.assertRaisesRegex(ValueError, "Unknown pipeline stages"):
                self.pipeline.run(stages=("platinum",))
            self.pipeline.run(stages=("silver",))
            self.assertFalse((output / "_READY.json").exists())
            self.pipeline.run(stages=("gold",))
        self.assertTrue((output / "_READY.json").exists())
        daily = self.spark.read.parquet(str(output / "gold/daily_sales_demand"))
        self.assertEqual(sum(row.transaction_count for row in daily.collect()), 6)

    def test_reuse_rebuilds_gold_with_existing_silver_quality(self):
        first = self.pipeline
        second = HMMedallionPipeline(
            str(self.source), str(self.root / "second"), batch_id="second", master="local[1]"
        )
        second.spark = self.spark
        third = HMMedallionPipeline(
            str(self.source), str(self.root / "third"), batch_id="third", master="local[1]"
        )
        third.spark = self.spark
        with patch("hm_reuse._keys", return_value=("bronze-key", "silver-key")), \
                patch.object(first, "create_spark_session", return_value=self.spark), \
                patch.object(second, "create_spark_session", return_value=self.spark), \
                patch.object(self.spark, "stop"):
            run_with_reuse(first)
            with patch.object(second, "ingest_bronze", side_effect=AssertionError("Bronze reran")), \
                    patch.object(second, "build_silver", side_effect=AssertionError("Silver reran")):
                run_with_reuse(second)
        with patch("hm_reuse._keys", return_value=("bronze-key", "new-silver-key")), \
                patch.object(third, "create_spark_session", return_value=self.spark), \
                patch.object(self.spark, "stop"), \
                patch.object(third, "ingest_bronze", side_effect=AssertionError("Bronze reran")):
            run_with_reuse(third)
        ready = json.loads((second.output_dir / "_READY.json").read_text())
        self.assertEqual(ready["quality_report"], "quality/regression.json")
        self.assertTrue(json.loads((second.output_dir / ready["quality_report"]).read_text())["quality_passed"])
        self.assertEqual(json.loads((second.output_dir / "_reuse.json").read_text())["stages_run"], ["gold"])
        self.assertEqual(self.spark.read.parquet(str(second.output_dir / "gold/daily_sales_demand")).count(), 3)
        self.assertTrue((first.output_dir / "_READY.json").exists())
        third_ready = json.loads((third.output_dir / "_READY.json").read_text())
        self.assertEqual(third_ready["quality_report"], "quality/third.json")
        self.assertEqual(json.loads((third.output_dir / "_reuse.json").read_text())["stages_run"], ["silver", "gold"])

    def test_failed_publication_callback_revokes_ready_and_reuse(self):
        output = self.pipeline.output_dir
        output.mkdir()
        (output / "_reuse.json").write_text("{}")
        with patch.object(self.pipeline, "_check_stage_inputs"), \
                patch.object(self.pipeline, "create_spark_session", return_value=self.spark), \
                patch.object(self.pipeline, "read_silver"), \
                patch.object(self.pipeline, "build_gold", return_value={}), \
                patch.object(self.spark, "stop"):
            def fail():
                raise ValueError("input changed")
            with self.assertRaisesRegex(ValueError, "input changed"):
                self.pipeline.run(stages=("gold",), on_success=fail)
        self.assertFalse((output / "_READY.json").exists())
        self.assertFalse((output / "_reuse.json").exists())

    def test_ingestion_retries_and_sample_isolation(self):
        self.pipeline.ingest_bronze()
        self.pipeline.batch_id = "retry"
        self.pipeline.ingest_bronze()
        self.assertEqual(self.spark.read.parquet(self.pipeline._bronze_path("transactions")).count(), 14)
        # Simulate a partial write outside the committed Bronze tree.
        partial = self.pipeline.output_dir / "_staging" / "interrupted"
        partial.mkdir(parents=True)
        (partial / "partial-data").write_text("not committed")
        self.pipeline.ingest_bronze()
        self.assertEqual(self.spark.read.parquet(self.pipeline._bronze_path("transactions")).count(), 14)
        self.pipeline.limit_rows = 1
        with self.assertRaisesRegex(ValueError, "Do not mix"):
            self.pipeline.ingest_bronze()
        self.pipeline.limit_rows = None
        self.write_transactions(self.valid)
        with self.assertRaisesRegex(ValueError, "Changed transaction snapshot"):
            self.pipeline.ingest_bronze()

    def test_fingerprint_tracks_content_not_mtime(self):
        path = self.source / "transactions_train.csv"
        before = _source_fingerprint(path)
        path.touch()
        self.assertEqual(before, _source_fingerprint(path))
        path.write_text(path.read_text().replace("2020", "2021"))
        self.assertNotEqual(before, _source_fingerprint(path))

    def test_csv_schema_drift_fails_explicitly(self):
        path = self.source / "transactions_train.csv"
        path.write_text("unexpected_column\nvalue\n")
        with self.assertRaisesRegex(ValueError, "Unexpected CSV schema"):
            _read_as_strings(self.spark, path, TRANSACTION_COLUMNS)

    def test_parquet_input(self):
        path = self.root / "input.parquet"
        self.spark.createDataFrame([("1",)], ["article_id"]).write.parquet(str(path))
        # Parquet directories are read by the helper, but the CLI expects single source files.
        self.assertEqual(_read_as_strings(self.spark, path, ["article_id"]).first().article_id, "1")

    def test_csv_quotes_and_multiline_are_preserved(self):
        path = self.source / "articles.csv"
        self.write("articles", ARTICLE_COLUMNS, [
            {"article_id": "1", "detail_desc": 'Cotton, "soft"\nand washable'}
        ])
        self.assertEqual(
            _read_as_strings(self.spark, path, ARTICLE_COLUMNS).first().detail_desc,
            'Cotton, "soft"\nand washable',
        )

    def test_empty_silver_blocks_gold(self):
        self.write_transactions([["bad", "c1", "1", "1", "1"]])
        self.pipeline.ingest_bronze()
        with self.assertRaisesRegex(ValueError, "quality gate failed"):
            self.pipeline.build_silver()
        self.assertFalse((self.pipeline.output_dir / "_READY.json").exists())

    def test_conflicting_reference_fails(self):
        self.write("customers", CUSTOMER_COLUMNS, [
            {"customer_id": "c1", "age": "25"},
            {"customer_id": "c1", "age": "30"},
        ])
        self.pipeline.ingest_bronze()
        with self.assertRaisesRegex(ValueError, "Conflicting customers"):
            self.pipeline.build_silver()

    def test_reference_versions_and_identical_duplicates(self):
        self.write("customers", CUSTOMER_COLUMNS, [
            {"customer_id": "c1", "age": "25"},
            {"customer_id": "c1", "age": "25"},
        ])
        self.pipeline.ingest_bronze()
        first = self.pipeline._latest_reference("customers", "customer_id", CUSTOMER_COLUMNS)
        self.assertEqual(first.count(), 1)
        self.assertEqual(first.first().age, "25")
        self.write("customers", CUSTOMER_COLUMNS, [{"customer_id": "c1", "age": "30"}])
        self.pipeline.ingest_bronze()
        latest = self.pipeline._latest_reference("customers", "customer_id", CUSTOMER_COLUMNS)
        self.assertEqual(latest.count(), 1)
        self.assertEqual(latest.first().age, "30")

    def test_argument_guards(self):
        with self.assertRaisesRegex(ValueError, "positive"):
            HMMedallionPipeline(".", ".", limit_rows=0)
        with self.assertRaisesRegex(ValueError, "filename"):
            HMMedallionPipeline(".", ".", batch_id="../escape")


if __name__ == "__main__":
    unittest.main()
