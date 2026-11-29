# H&M Data Engineering Learning Project

This project builds a repeatable PySpark pipeline for the H&M Fashion
Transactions dataset. It uses the Medallion Architecture to turn raw
transaction, article, and customer files into trusted transaction data and
consumer-ready retail metrics. Real-time processing, recommendations served
online, and model training are outside the initial scope.

## Source and reproducibility

The input is the Kaggle H&M Fashion Transactions dataset in CSV or Parquet
format. A run expects the following files in `HM_DATASET_DIR`:

```text
transactions_train.csv|parquet
articles.csv|parquet
customers.csv|parquet
```

The dataset is suitable for distributed processing because the transaction
history is large, append-oriented, and joined to reference tables. The source
is external and may contain missing values, invalid identifiers, duplicates, or
schema changes. Download it separately according to its licence; source data
and credentials are intentionally not committed to this repository.

The original source is the [H&M Personalized Fashion Recommendations
competition](https://www.kaggle.com/competitions/h-and-m-personalized-fashion-recommendations/data).
Follow Kaggle's access rules and competition terms; this project does not grant
redistribution rights. The current VM contains pre-converted Parquet files.
Their original conversion procedure/version has not yet been recorded; preserve
that provenance before claiming exact reproduction of the original CSV dataset.
Per-run archives/checksums reproduce the inputs supplied to this pipeline, not
an undocumented prior conversion.

## Medallion layers

### Bronze: preserve and trace

Each source is read as strings and written to Parquet without business
transformation. Every row receives `source_file`, `ingestion_timestamp`, and
`batch_id`, plus a content SHA-256 `source_fingerprint`. Original files are
archived unchanged under `raw/<dataset>/<sha256>/`. Bronze is organized by
dataset and content version. Writes are staged outside Bronze and renamed
into place only after Spark finishes, so interrupted writes are not read on
retry. Already committed contents are skipped even when the batch ID changes.
CSV headers and Parquet columns must match the declared contract; schema
changes fail explicitly and require a reviewed schema update.

This commit protocol supports a local/shared POSIX filesystem, not object-store
URIs. Runs against the same output root take an exclusive lock. Different sample
limits and full datasets cannot share a root. Legacy output layouts require a
fresh root; no old data is deleted or migrated automatically. Changed transaction
snapshots also require a fresh root to prevent overlapping historical purchases
being counted twice. Incremental late-arrival ingestion is not implemented.
Allow disk capacity for the original-file archive as well as processed outputs.

### Silver: validate, standardize, and enrich

The Silver grain is one accepted H&M transaction (`t_dat`, customer, article,
price, and sales channel). The pipeline:

- casts dates, identifiers, and prices to explicit types;
- rejects records with invalid dates or IDs, non-positive prices, or unsupported
  sales channels to `silver/rejected_transactions`;
- preserves identical transaction observations: without a unique purchase ID,
  identical rows can represent genuine repeat purchases;
- removes exact reference duplicates, rejects conflicting values within a
  reference version, and selects the latest ingested version per key;
- fills missing descriptive attributes with `UNKNOWN` and derives `age_group`;
- derives `transaction_year`, `transaction_month`, and a northern-hemisphere
  season (`SPRING`, `SUMMER`, `AUTUMN`, `WINTER`);
- partitions the reusable `master_transactions` output by transaction date;
- retains transaction lineage, adds calendar fields and reference-match flags,
  and treats blank text and invalid/out-of-range ages as unknown.

Each run writes JSON quality evidence under `quality/<batch_id>.json`, including
Bronze, rejected, accepted, Silver, unmatched-reference, invalid-Silver, and
duplicate-removal counts. Duplicate removal is now zero by policy. Non-empty
Silver, valid required fields and exact input/accepted/rejected accounting are
enforced before Gold. Missing reference matches are flagged and counted, not
rejected, so accepted transactions are retained.

### Reproducing report results

Open `notebooks/report_results.ipynb` in Jupyter or VS Code using a Python
environment with pandas, PyArrow, and IPython. Set `CORE_RUN` and
`RANKINGS_RUN` to completed local output directories, then run all cells.
The notebook reads existing Parquet and quality files; it does not rerun or
modify the pipeline. The original production artifact lacks the later age
rankings, so those require a Gold-only rerun. Verify that both runs use the
same Silver data before comparing their results.

### Gold: serve a defined outcome

Gold outputs support retail demand and merchandising analysis:

- `daily_sales_demand`: daily transaction count, customers, sales, and average
  price, split by sales channel;
- `customer_segment_preferences`: top product and colour preferences by age
  group and club-member status;
- `top_articles_by_age_group`: the ten articles with the most transaction
  rows per age group, including product details, distinct customers and
  sales days; membership statuses are combined and unknown ages form their
  own group. Ties are ordered by article ID;
- `top_articles_by_age_and_audience`: the ten most purchased articles per
  age group and article `index_group_name`, restricted to `Ladieswear` and
  `Menswear`. These are article categories, not customer gender; other
  categories such as `Sport`, `Divided` and `Baby/Children` are excluded;
- `inventory_velocity`: sales-day, recency, actual final-30-day purchase counts
  and no-recent-sales indicators by article, including never-sold articles;
- `product_demand_velocity`: observed-demand and recency metrics with
  `no_recent_sales_30d`, clearly distinguished from physical stock or
  actual deadstock;
- `seasonal_trend_performance`: transaction volume and distinct customers/articles
  by year, season, garment group, and colour;
- `top_seasonal_colours`: the five colours with the most transaction rows
  per calendar year and season, summed across garment groups. Unknown colours
  are excluded; ties are ordered alphabetically. Winter groups January,
  February and December of the same calendar year, not a continuous winter;
- `customer_engagement`: purchase count, active sales days, distinct articles,
  spend, and first/last purchase date by customer and demographic segment;
- `recommendation_features`: customer/article interaction and spend features.

Gold is purpose-specific while Silver remains reusable; the interaction-feature
table is not necessarily small. Daily, recommendation and inventory counts are
reconciled to Silver, and daily/recommendation spend totals must match exactly.
Ranked outputs intentionally omit lower-ranked combinations and cannot be
reconciled to the full Silver transaction count. The final 30-day window
includes the dataset maximum date and the preceding
29 days, not the current calendar date. "Deadstock" is a no-observed-recent-sales
proxy, not evidence of stock on hand. Source price units must not be presented as
currency revenue without verifying the source's normalization.

Consumers must require `_READY.json`, written atomically only after every Gold
write and reconciliation succeeds. It is revoked at the start of a rerun.
Individual Parquet tables are not an atomic multi-table transaction. Prefer
immutable per-run roots (as in Actions), and consume only completed runs.

## Run locally

```bash
cd /home/ubuntu/group15
source ~/spark-env/bin/activate
export HM_DATASET_DIR=/path/to/HMDataSet
python run_pipeline.py hm
```

For a bounded development run:

```bash
python run_pipeline.py hm --limit-rows 1000 --output-dir /tmp/hm-smoke
```

Use `--batch-id` to label lineage and quality reports. Retry safety is based on
committed source contents, not the label alone. Outputs
default to `DAT535_OUTPUT_DIR` or `~/spark-lab-data/hm`.

### Running layers independently

The pipeline code is split per layer: `hm_bronze.py`, `hm_silver.py`, and
`hm_gold.py` contain the layer implementations (sharing configuration and
helpers from `hm_common.py`), and `hm_medallion_pipeline.py` orchestrates
them. Each layer module is directly runnable; the layers communicate through
the persisted Parquet in the shared `--output-dir`, so the stages chain
without re-reading the source dataset:

```bash
python hm_bronze.py --output-dir /tmp/hm-staged   # reads HM_DATASET_DIR once
python hm_silver.py --output-dir /tmp/hm-staged   # reads bronze/ only
python hm_gold.py --output-dir /tmp/hm-staged     # reads silver/ and bronze/articles
```

Bronze skips unchanged source files (same SHA-256 content), so repeated runs do
not re-ingest the dataset. Silver and Gold never read the dataset directory at
all. Running a stage out of order fails with an explicit message naming the
missing upstream layer. Rerunning any stage revokes `_READY.json`; it is
rewritten only after the gold stage completes and reconciles against Silver.
`run_pipeline.py hm` still runs all three stages in sequence.

## Delivery and operations

The development workflow validates Python source and runs the pipeline on
`dev`; the production workflow does the same on `main`. The scheduled workflow
runs monthly and all workflows upload Bronze, Silver, Gold, rejected records,
and quality evidence as run artifacts. Configure the self-hosted runner with
Spark, Java, PySpark, and `HM_DATASET_DIR` before enabling scheduled execution.

Dev pushes and production runs look for compatible, successfully published
upstream layers in previous run directories for the same environment. They
copy those layers into a new run directory, keeping prior runs separate:

- If source fingerprints, sample limit, runtime settings and Bronze/Silver
  code match, reuse Bronze and Silver and rebuild Gold.
- If only Silver code changed, reuse Bronze and rebuild Silver and Gold.
- If source fingerprints, Bronze code or the recorded runtime settings changed,
  rebuild all layers in the new directory. A changed transaction snapshot is
  therefore never appended to the previous snapshot.

Reused Silver retains its original quality report and lineage; `_READY.json`
points to that report. `_reuse.json` records compatibility keys and the source
run. Runs without this metadata, failed runs, and pull-request runs are not
reusable candidates. Pull requests run all stages in isolation; the scheduled
workflow continues to run all stages. Manually rerunning a stage invalidates
that run's reuse metadata. Old outputs require disk space: reuse copies files
rather than sharing writable data. No automatic cleanup is performed.

Compatibility records PySpark/Python versions and configured Spark settings,
but cannot detect an in-place replacement of Java or the Spark cluster. Set
`DAT535_CACHE_RUNTIME_VERSION` to a new value when those installations change.
Do not modify completed run files manually; reuse assumes published outputs
remain intact. The first run after enabling reuse must build all layers because
older runs do not have the necessary compatibility metadata.

The `dev` workflow intentionally processes 100,000 rows per source by default
so it fits the small self-hosted VM. Set the repository/environment variable
`HM_DEV_LIMIT_ROWS` to change the development sample size. Full-dataset runs
should use the production workflow on a larger or cluster-backed Spark
resource.

### GitHub Actions setup

These workflows use a **self-hosted** GitHub Actions runner because the dataset
is local to the Spark machine. On the machine that has the dataset and Spark:

1. In GitHub, open **Settings > Actions > Runners > New self-hosted runner**,
   follow the generated commands, and add the runner to this repository.
2. Install Java, Spark, PySpark, and `findspark`; verify that
   `~/spark-env/bin/python` can import `pyspark`.
3. Put the source files in the runner's configured dataset directory:
   `/home/ubuntu/HMDataSet` by default.
4. If using a Spark standalone cluster, start the master and worker and create
   a repository variable named `SPARK_MASTER_URL`, for example
   `spark://spark-host:7077`. Without that variable, the workflow uses
   `local[2]` on the runner to keep memory use bounded.
5. If the dataset is elsewhere, create the repository variable
   `HM_DATASET_DIR` with the absolute path. Variables are configured under
   **Settings > Secrets and variables > Actions > Variables**.

Pushes to `dev` run the development workflow. After reviewing the result,
merge to `main` to run the production workflow. The **Pipeline** workflow can
also be started manually from **Actions > Pipeline > Run workflow** and runs
monthly on the first day of the month. Open the completed run to download the
Parquet layers and the JSON quality evidence as artifacts.

Changes should be tested with `python -m py_compile hm_common.py hm_bronze.py
hm_silver.py hm_gold.py hm_medallion_pipeline.py hm_reuse.py run_pipeline.py` and the
synthetic regression suite before deployment:

```bash
source ~/spark-env/bin/activate
SPARK_DRIVER_MEMORY=512m SPARK_EXECUTOR_MEMORY=512m SPARK_SHUFFLE_PARTITIONS=2 \
  PYSPARK_SUBMIT_ARGS='--driver-memory 512m pyspark-shell' \
  python -m unittest discover -s tests -v
```

The tests use temporary synthetic CSV/Parquet inputs, not the H&M dataset.
All workflows run this suite before processing data and share a concurrency
group to avoid overlapping Actions jobs on the small runner. Dev and production
upload available quality reports even on failure. This does not serialize
manually started jobs against different output directories.

Run a bounded real-data batch in a fresh directory after VM cleanup. Full-scale
production validation and measured performance tuning remain outstanding.
Logs include row
counts and quality metrics; failed input discovery, Spark failures, or quality
processing failures fail the workflow instead of producing success-shaped
output.
