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

Each lab starts cold: if an earlier lab's tables are missing, a catch-up step rebuilds them. You can do them in any order.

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

- Notebooks are generated: edit `tools/build_notebooks.py`, then run `python3 tools/build_notebooks.py`.
- Test every lab in a fresh folder with `LAB_WORKDIR=<empty dir> python tools/run_all.py` (needs pyspark 3.5, delta-spark 3.2, nbclient and Java). If `SPARK_HOME` points at another Spark, unset it first.

**Tested:** all four labs pass on Spark 3.5.1 + Delta 3.2.0 (the Colab setup), run in order and each from a cold start. Databricks Free Edition run: pending.

Licence: Apache 2.0.
