# Clean Data Engineering labs

Free, hands-on labs for the training modules on [cleandataengineering.ai](https://cleandataengineering.ai/learn/modules/).
Each lab is one notebook that runs with no edits on **Databricks Free Edition**, **Google Colab** or a laptop with Java.
Check cells print **PASSED** or **TRY AGAIN** with a hint, so you know when you've got it right.

## Module: From sources to gold on Databricks (mid-level)

| Lab | What you do | Time | Open |
|---|---|---|---|
| 1. Land files into bronze | Incremental loading with a checkpoint (Auto Loader on Databricks); safe reruns | 25 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/01_land_to_bronze.ipynb) |
| 2. Bronze to silver | Safe types, quarantine with reasons, latest-version de-duplication, MERGE vs INSERT | 30 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/02_bronze_to_silver.ipynb) |
| 3. Silver to gold | Star schema with Unknown rows; totals that reconcile | 30 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/03_silver_to_gold.ipynb) |
| 4. Maintenance and cost | Small files, OPTIMIZE, history, time travel, VACUUM; what drives the bill | 25 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/04_maintenance_and_cost.ipynb) |

## Module: Spark performance, measured (mid-level)

No data to download: each lab generates its own with `spark.range`.

| Lab | What you do | Time | Open |
|---|---|---|---|
| 1. Read the plan | Narrow vs wide steps; find and count shuffles (`Exchange`) | 25 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/spark_01_read_the_plan.ipynb) |
| 2. Joins | Shuffle join vs broadcast join: plans, times, same answer | 25 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/spark_02_joins.ipynb) |
| 3. Skew | Measure max/median partition size, salt the hot key, two-step aggregation | 30 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/spark_03_skew.ipynb) |
| 4. Files and partitions | 200 small files vs 4; partition pruning proven by the files read | 25 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/spark_04_files_and_partitions.ipynb) |

Each lab starts cold: if an earlier lab's tables are missing, a catch-up step rebuilds them. You can do them in any order.

## Module: Python for data work (newcomer)

Plain Python, pandas and DuckDB: no Spark, no cluster. Runs on Colab, on Databricks or on a laptop.
Some cells are left for you to fill in; the check cell under each one says PASSED or TRY AGAIN.

| Lab | What you do | Time | Open |
|---|---|---|---|
| 1. Read a file and look at it | `read_csv`, shape and types, filter, sort, `merge`, `groupby` | 25 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/py_01_read_and_look.ipynb) |
| 2. Clean the mess | Read as text, find duplicates, bad numbers, bad dates and orphans; quarantine with reasons; keep the latest version | 35 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/py_02_clean_the_mess.ipynb) |
| 3. SQL from Python | DuckDB on DataFrames and Parquet; the same revenue two ways | 30 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/py_03_sql_from_python.ipynb) |
| 4. Tests and a tiny pipeline | A table of test cases, a test that must fail, daily reconciliation checks, an end-to-end run | 35 min | [Colab](https://colab.research.google.com/github/dataagentsai/cde-labs/blob/main/labs/py_04_tests_and_a_pipeline.ipynb) |

## Run on Databricks Free Edition

1. Sign up free at [databricks.com/learn/free-edition](https://www.databricks.com/learn/free-edition).
2. **Workspace → Create → Git folder**, paste `https://github.com/dataagentsai/cde-labs`.
3. Open a notebook in `labs/`, attach **serverless** compute, and run all.

Tables go to `workspace.cde_labs`, and files go to the volume `/Volumes/workspace/cde_labs/files`.

## Run on Google Colab

Click a Colab link above. The first cell installs Spark 3.5 and Delta 3.2 (about a minute). Tables live in the session and disappear when it ends.

## The data

`data/` holds a small coffee shop's customers, products and two days of orders. Day 2 is messy on purpose: duplicates, updates, rows that break the rules and an unknown product.
`python3 tools/gen_data.py` regenerates it and the expected numbers (`data/expected.json`) the check cells use.

## For maintainers

- Notebooks are generated: edit `tools/build_notebooks.py` (sources to gold), `tools/build_spark_notebooks.py` (Spark) or `tools/build_python_notebooks.py` (Python), then run them.
- The Python labs have exercise cells, so `tools/test_python_labs.py` fills in worked answers, runs every lab, and also runs each lab unsolved to prove it stops at a check (needs pandas, duckdb, nbclient, ipykernel).
- Test every lab in a fresh folder with `LAB_WORKDIR=<empty dir> python tools/run_all.py` (needs pyspark 3.5, delta-spark 3.2, nbclient and Java). If `SPARK_HOME` points at another Spark, unset it first.

**Tested:** all twelve labs pass on Spark 3.5.1 + Delta 3.2.0 (the Colab setup), each from a cold start; the sources-to-gold labs also in order; the Python labs solved and unsolved on Python 3.15 with pandas 3. Databricks Free Edition run: pending.

Licence: Apache 2.0.
