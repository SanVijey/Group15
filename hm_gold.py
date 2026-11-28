#!/usr/bin/env python3
"""Gold layer: serve consumer-shaped analytical outputs.

Rebuilds <output-dir>/gold from the materialized Silver layer in the same
output directory (plus the Bronze article catalog for never-sold coverage);
the original source dataset is never read. Every Gold table is reconciled
against Silver totals where applicable after writing, and the run fails on
any mismatch. Ranked outputs intentionally exclude lower-ranked rows.

Requires the silver stage (hm_silver.py) to have completed first.
Run standalone with: python hm_gold.py [--output-dir ...]
"""

from __future__ import annotations

from typing import Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from hm_common import LOGGER, PipelineContext


def _top_articles_by_group(silver: DataFrame, group_columns: list[str]) -> DataFrame:
    article_window = Window.partitionBy(*group_columns).orderBy(
        F.desc("total_units_sold"), F.asc("article_id")
    )
    return (
        silver.groupBy(*group_columns, "article_id")
        .agg(
            F.max("prod_name").alias("prod_name"),
            F.max("product_type_name").alias("product_type_name"),
            F.max("colour_group_name").alias("colour_group_name"),
            F.count("*").alias("total_units_sold"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.countDistinct("transaction_date").alias("sales_days"),
        )
        .withColumn("article_rank", F.row_number().over(article_window))
        .filter(F.col("article_rank") <= 10)
    )


def _top_articles_by_age(silver: DataFrame) -> DataFrame:
    return _top_articles_by_group(silver, ["age_group"])


def _top_articles_by_age_and_audience(silver: DataFrame) -> DataFrame:
    audience = silver.filter(F.col("index_group_name").isin("Ladieswear", "Menswear"))
    return _top_articles_by_group(audience, ["age_group", "index_group_name"])


def _top_seasonal_colours(seasonal_trends: DataFrame) -> DataFrame:
    ranking = Window.partitionBy("transaction_year", "season").orderBy(
        F.desc("transaction_count"), F.asc("colour_group_name")
    )
    return (
        seasonal_trends.filter(F.col("colour_group_name") != "UNKNOWN")
        .groupBy("transaction_year", "season", "colour_group_name")
        .agg(F.sum("transaction_count").alias("transaction_count"))
        .withColumn("colour_rank", F.row_number().over(ranking))
        .filter(F.col("colour_rank") <= 5)
    )


class GoldLayer:
    """Build the purpose-specific Gold tables from Silver."""

    def __init__(self, context: PipelineContext) -> None:
        self.context = context

    def build(self, silver: DataFrame) -> Dict[str, DataFrame]:
        context = self.context
        spark = context.require_spark()

        segment_window = Window.partitionBy("age_group", "club_member_status").orderBy(
            F.desc("total_units"), F.asc("garment_group_name"), F.asc("colour_group_name")
        )
        segment = (
            silver.groupBy(
                "age_group",
                "club_member_status",
                "garment_group_name",
                "colour_group_name",
            )
            .agg(
                F.sum(F.lit(1)).alias("total_units"),
                F.countDistinct("customer_id").alias("unique_customers"),
                F.countDistinct("article_id").alias("unique_articles"),
            )
            .withColumn("preference_rank", F.row_number().over(segment_window))
            .filter(F.col("preference_rank") <= 10)
        )

        max_date = silver.agg(F.max("transaction_date").alias("max_date")).first()["max_date"]
        if max_date is None:
            raise ValueError("Cannot publish Gold from empty Silver")
        recent = F.col("transaction_date").between(
            F.date_sub(F.lit(max_date), 29), F.lit(max_date)
        )
        inventory_metrics = (
            silver.groupBy("article_id")
            .agg(
                F.count(F.lit(1)).alias("total_units_sold"),
                F.countDistinct("customer_id").alias("unique_customers"),
                F.countDistinct("transaction_date").alias("sales_days"),
                F.max("transaction_date").alias("last_sale_date"),
                F.sum(F.when(recent, 1).otherwise(0)).alias("recent_units_30d"),
            )
        )
        article_catalogue = spark.read.option("mergeSchema", "true").parquet(
            context._bronze_path("articles")
        ).select(
            F.col("article_id").cast("long").alias("article_id")
        ).filter("article_id IS NOT NULL AND article_id > 0").distinct()
        all_articles = article_catalogue.union(
            silver.select("article_id").distinct()
        ).distinct()
        inventory = (
            all_articles.join(
                article_catalogue.withColumn("in_article_catalogue", F.lit(True)),
                "article_id",
                "left",
            )
            .join(inventory_metrics, "article_id", "left")
            .withColumn("total_units_sold", F.coalesce(F.col("total_units_sold"), F.lit(0)))
            .withColumn("in_article_catalogue", F.coalesce(F.col("in_article_catalogue"), F.lit(False)))
            .withColumn("unique_customers", F.coalesce(F.col("unique_customers"), F.lit(0)))
            .withColumn("sales_days", F.coalesce(F.col("sales_days"), F.lit(0)))
            .withColumn("dataset_max_date", F.lit(max_date).cast("date"))
            .withColumn(
                "recent_units_30d",
                F.coalesce(F.col("recent_units_30d"), F.lit(0)),
            )
            .withColumn(
                "deadstock_last_30d",
                F.col("recent_units_30d") == 0,
            )
            .withColumn(
                "no_recent_sales_30d",
                F.col("recent_units_30d") == 0,
            )
            .withColumn(
                "days_since_last_sale",
                F.when(
                    F.col("last_sale_date").isNotNull(),
                    F.datediff(F.lit(max_date), F.col("last_sale_date")),
                ),
            )
        )

        product_demand = inventory.select(
            "article_id",
            "total_units_sold",
            "unique_customers",
            "sales_days",
            "last_sale_date",
            "dataset_max_date",
            "recent_units_30d",
            "no_recent_sales_30d",
            "days_since_last_sale",
            "in_article_catalogue",
        )

        seasonal_trends = (
            silver.groupBy(
                "transaction_year",
                "season",
                "garment_group_name",
                "colour_group_name",
            )
            .agg(
                F.count("*").alias("transaction_count"),
                F.countDistinct("customer_id").alias("unique_customers"),
                F.countDistinct("article_id").alias("unique_articles"),
            )
        )

        customer_engagement = (
            silver.groupBy("customer_id", "age_group", "club_member_status")
            .agg(
                F.count("*").alias("purchase_count"),
                F.countDistinct("transaction_date").alias("active_days"),
                F.countDistinct("article_id").alias("distinct_articles"),
                F.sum("price").alias("total_spend"),
                F.min("transaction_date").alias("first_purchase_date"),
                F.max("transaction_date").alias("last_purchase_date"),
            )
        )

        recommendation_window = Window.partitionBy("customer_id").orderBy(
            F.desc("interaction_count"), F.desc("last_purchase_date"), F.asc("article_id")
        )
        recommendations = (
            silver.groupBy("customer_id", "article_id")
            .agg(
                F.count(F.lit(1)).alias("interaction_count"),
                F.sum("price").alias("total_spend"),
                F.max("transaction_date").alias("last_purchase_date"),
            )
            .withColumn("customer_item_rank", F.row_number().over(recommendation_window))
        )

        outputs = {
            "customer_segment_preferences": segment,
            "top_articles_by_age_group": _top_articles_by_age(silver),
            "top_articles_by_age_and_audience": _top_articles_by_age_and_audience(silver),
            "inventory_velocity": inventory,
            "product_demand_velocity": product_demand,
            "seasonal_trend_performance": seasonal_trends,
            "top_seasonal_colours": _top_seasonal_colours(seasonal_trends),
            "customer_engagement": customer_engagement,
            "recommendation_features": recommendations,
            "daily_sales_demand": silver.groupBy("transaction_date", "sales_channel_id").agg(
                F.count("*").alias("transaction_count"),
                F.countDistinct("customer_id").alias("unique_customers"),
                F.sum("price").alias("total_sales"),
                F.avg("price").alias("average_price"),
            ),
        }
        for name, frame in outputs.items():
            frame.write.mode("overwrite").parquet(context._gold_path(name))
            LOGGER.info("Gold %s written", name)
        expected = silver.agg(F.count("*").alias("units"), F.sum("price").alias("sales")).first()
        for name, units, sales in (
            ("daily_sales_demand", "transaction_count", "total_sales"),
            ("recommendation_features", "interaction_count", "total_spend"),
            ("inventory_velocity", "total_units_sold", None),
            ("product_demand_velocity", "total_units_sold", None),
            ("seasonal_trend_performance", "transaction_count", None),
            ("customer_engagement", "purchase_count", "total_spend"),
        ):
            written = spark.read.parquet(context._gold_path(name))
            actual = written.agg(
                F.sum(units).alias("units"),
                F.sum(sales).alias("sales") if sales else F.lit(None).alias("sales"),
            ).first()
            if actual["units"] != expected["units"] or (sales and actual["sales"] != expected["sales"]):
                raise ValueError(f"Gold reconciliation failed for {name}: {actual} != {expected}")
        return outputs


if __name__ == "__main__":
    from hm_medallion_pipeline import run_stages

    run_stages(("gold",))
