"""Build the lab notebooks (labs/*.ipynb) from the cell lists below.

    python3 tools/build_notebooks.py

Every notebook runs in three places with no edits: Databricks Free Edition (serverless), Google Colab,
or a laptop with Java. The setup cell works out where it is. Each lab can start cold: if the previous
lab's tables are missing, a catch-up step rebuilds them, so the labs also work one at a time in Colab.
Check cells print PASSED or TRY AGAIN; the numbers they expect come from tools/gen_data.py.
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPO = "dataagentsai/cde-labs"
EXP = json.loads((ROOT / "data" / "expected.json").read_text())


def md(s):
    return {"cell_type": "markdown", "metadata": {}, "source": s.strip("\n")}


def code(s):
    return {"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [], "source": s.strip("\n")}


def header(n, slug, title, minutes, goal, steps, module="From sources to gold on Databricks"):
    colab = f"https://colab.research.google.com/github/{REPO}/blob/main/labs/{slug}.ipynb"
    return md(f"""
# Lab {n}: {title}

**Module:** {module} · **Level:** Mid-level · **Time:** about {minutes} minutes

**Goal:** {goal}

**You will:**
{steps}

**Where to run it (all free):**
- **Databricks Free Edition:** Workspace → Create → Git folder → paste `https://github.com/{REPO}` → open `labs/{slug}`. Attach to serverless compute and run all.
- **Google Colab:** [Open in Colab]({colab}). The first cell installs Spark and Delta (about 1 minute).

Check cells print **PASSED** or **TRY AGAIN** with a hint. If one fails, read the hint, fix the cell above it, and run again.
""")


SETUP = r'''
# Setup: finds out where it is running (Databricks, Colab or laptop) and prepares Spark, tables and files.
import os, shutil, urllib.request, importlib.util
ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
RAW_URL = "https://raw.githubusercontent.com/dataagentsai/cde-labs/main/data"

if ON_DATABRICKS:
    spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.cde_labs")
    spark.sql("CREATE VOLUME IF NOT EXISTS workspace.cde_labs.files")
    BASE = "/Volumes/workspace/cde_labs/files"
    def T(name): return f"workspace.cde_labs.{name}"
else:
    if importlib.util.find_spec("delta") is None:          # Colab: install Spark 3.5 + Delta 3.2 once
        import subprocess, sys
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "pyspark==3.5.3", "delta-spark==3.2.1"])
    import sys
    os.environ["PYSPARK_PYTHON"] = sys.executable       # Spark's workers use this notebook's Python
    from pyspark.sql import SparkSession
    from delta import configure_spark_with_delta_pip
    BASE = os.path.abspath("cde_labs_files")
    os.makedirs(BASE, exist_ok=True)
    builder = (SparkSession.builder.appName("cde-labs").master("local[2]").enableHiveSupport()   # tables survive between labs
               .config("spark.sql.warehouse.dir", os.path.join(BASE, "warehouse"))
               .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={BASE}")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.shuffle.partitions", "4").config("spark.ui.showConsoleProgress", "false"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("CREATE DATABASE IF NOT EXISTS cde_labs")
    def T(name): return f"cde_labs.{name}"

from pyspark.sql import functions as F
from pyspark.sql.window import Window


def rm(path):
    if ON_DATABRICKS:
        dbutils.fs.rm(path, True)
    else:
        shutil.rmtree(path, ignore_errors=True)


def fetch(rel):
    """Copy one data file into BASE/data/rel: from the cloned repo if it's there, else from GitHub."""
    dst = os.path.join(BASE, "data", rel)
    if os.path.exists(dst):
        return dst
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    for local in (os.path.join("data", rel), os.path.join("..", "data", rel)):
        if os.path.exists(local):
            shutil.copy(local, dst)
            return dst
    urllib.request.urlretrieve(f"{RAW_URL}/{rel}", dst)
    return dst


def check(label, ok, hint=""):
    print(("PASSED      " if ok else "TRY AGAIN   ") + label + ("" if ok else "\n            hint: " + hint))
    assert ok, label


def exists(name):
    return spark.catalog.tableExists(T(name))


LANDING = f"{BASE}/landing/orders"
DAYS = {1: "orders/orders_2026-11-01.csv", 2: "orders/orders_2026-11-02.csv"}


def arrive(day):
    """The source system drops one day's file into the landing folder."""
    os.makedirs(LANDING, exist_ok=True)
    shutil.copy(fetch(DAYS[day]), os.path.join(LANDING, os.path.basename(DAYS[day])))


print("Running on", "Databricks" if ON_DATABRICKS else "Colab or laptop", "| files in", BASE)
'''

CATCH_UP = r'''
# Catch-up: if an earlier lab's tables are missing (for example a fresh Colab session), rebuild them quickly.
BRONZE_COLS = ["order_id", "customer_id", "product_id", "quantity", "order_ts", "updated_at", "status"]


def silver_frames(bronze):
    typed = bronze.select(
        "order_id", "customer_id", "product_id", "status", "_source_file",
        F.expr("try_cast(quantity AS INT)").alias("quantity"),
        F.expr("try_to_timestamp(order_ts, 'yyyy-MM-dd HH:mm:ss')").alias("order_ts"),
        F.expr("try_to_timestamp(updated_at, 'yyyy-MM-dd HH:mm:ss')").alias("updated_at"),
        F.col("quantity").alias("quantity_raw"))
    reason = (F.when(F.col("quantity").isNull(), "quantity is not a number")
               .when(F.col("quantity") <= 0, "quantity must be positive")
               .when(F.col("customer_id").isNull() | (F.trim("customer_id") == ""), "missing customer")
               .when(F.col("order_ts").isNull(), "order date is not a real date"))
    checked = typed.withColumn("reject_reason", reason)
    good = checked.filter("reject_reason IS NULL").drop("reject_reason", "quantity_raw")
    bad = checked.filter("reject_reason IS NOT NULL")
    latest = (good.withColumn("rn", F.row_number().over(Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())))
                  .filter("rn = 1").drop("rn", "_source_file"))
    return latest, bad


def catch_up(upto):
    if upto in ("bronze", "silver", "gold") and not exists("bronze_orders"):
        print("catch-up: building bronze_orders")
        frames = [spark.read.option("header", "true").csv(fetch(rel)).withColumn("_source_file", F.lit(os.path.basename(rel)))
                  for rel in DAYS.values()]
        frames[0].unionByName(frames[1]).withColumn("_ingested_at", F.current_timestamp()) \
            .write.format("delta").mode("overwrite").saveAsTable(T("bronze_orders"))
    if upto in ("silver", "gold") and not exists("silver_orders"):
        print("catch-up: building silver_orders")
        latest, bad = silver_frames(spark.table(T("bronze_orders")))
        latest.write.format("delta").mode("overwrite").saveAsTable(T("silver_orders"))
        bad.write.format("delta").mode("overwrite").saveAsTable(T("silver_orders_quarantine"))
    if upto == "gold" and not exists("fact_sales"):
        print("catch-up: building gold tables")
        build_gold()
'''

GOLD = r'''
def build_gold():
    customers = spark.read.option("header", "true").csv(fetch("customers.csv"))
    products = spark.read.option("header", "true").csv(fetch("products.csv")) \
        .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
    unknown_c = spark.createDataFrame([("UNKNOWN", "Unknown customer", "Unknown", None)], "customer_id string, name string, city string, signup_date string")
    unknown_p = spark.createDataFrame([("UNKNOWN", "Unknown product", "Unknown", None)], "product_id string, name string, category string, unit_price decimal(10,2)")
    dim_customer = customers.unionByName(unknown_c)
    dim_product = products.unionByName(unknown_p)
    dim_customer.write.format("delta").mode("overwrite").saveAsTable(T("dim_customer"))
    dim_product.write.format("delta").mode("overwrite").saveAsTable(T("dim_product"))

    known_p = dim_product.filter("product_id <> 'UNKNOWN'").select("product_id", "unit_price")
    known_c = dim_customer.filter("customer_id <> 'UNKNOWN'").select(F.col("customer_id").alias("c_id"))
    fact = (spark.table(T("silver_orders")).filter("status = 'placed'")
            .join(known_p, "product_id", "left")
            .join(known_c, F.col("customer_id") == F.col("c_id"), "left")
            .select("order_id",
                    F.when(F.col("c_id").isNull(), "UNKNOWN").otherwise(F.col("customer_id")).alias("customer_id"),
                    F.when(F.col("unit_price").isNull(), "UNKNOWN").otherwise(F.col("product_id")).alias("product_id"),
                    F.to_date("order_ts").alias("order_date"), "quantity", "unit_price",
                    (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)").alias("revenue")))
    fact.write.format("delta").mode("overwrite").saveAsTable(T("fact_sales"))
    spark.sql(f"""
        CREATE OR REPLACE TABLE {T('gold_daily_revenue')} USING DELTA AS
        SELECT f.order_date, p.category, COUNT(*) AS orders, SUM(f.revenue) AS revenue
        FROM {T('fact_sales')} f JOIN {T('dim_product')} p ON f.product_id = p.product_id
        GROUP BY f.order_date, p.category""")
'''


# ------------------------------------------------------------------ Lab 1
lab1 = [
    header(1, "01_land_to_bronze", "Land files into bronze, incrementally", 25,
           "load each new file from the source into a bronze Delta table exactly once, keeping the raw values and where each row came from.",
           "1. Drop day 1's orders file into a landing folder.\n2. Load it into `bronze_orders` with a streaming read and a checkpoint.\n"
           "3. Drop day 2's file and run the same code: only the new file is loaded.\n4. Run it again with nothing new: nothing changes."),
    code(SETUP),
    md("""
## Start fresh

This lab owns the bronze table and the landing folder. The next cell removes them, so you can rerun the lab from the top as often as you like.
"""),
    code('''
spark.sql(f"DROP TABLE IF EXISTS {T('bronze_orders')}")
for p in (LANDING, f"{BASE}/_checkpoints"):
    rm(p)
print("clean slate")
'''),
    md("""
## Step 1: day 1's file arrives

In real life the source system (a shop, an app, an export job) writes files into a landing folder. Here, `arrive(1)` plays the source.
"""),
    code('''
arrive(1)
print(os.listdir(LANDING))
'''),
    md("""
## Step 2: load new files into bronze

Bronze keeps the data **as it arrived**: every column as text, nothing fixed or removed. We add two columns that answer "where did this row come from, and when?": `_source_file` and `_ingested_at`.

The read is a **stream with a checkpoint**. The checkpoint is a small folder where Spark records which files it has already loaded. That is what makes "load each file exactly once" true. `trigger(availableNow=True)` means: load whatever is new, then stop. It's a batch job with a memory.

On Databricks this uses **Auto Loader** (`cloudFiles`), which is built for exactly this. Elsewhere, Spark's plain file stream does the same job for a small folder.
"""),
    code('''
BRONZE_SCHEMA = "order_id string, customer_id string, product_id string, quantity string, order_ts string, updated_at string, status string"
CHECKPOINT = f"{BASE}/_checkpoints/bronze_orders"


def ingest_bronze():
    if ON_DATABRICKS:
        reader = (spark.readStream.format("cloudFiles")
                  .option("cloudFiles.format", "csv")
                  .option("cloudFiles.schemaLocation", CHECKPOINT + "_schema")
                  .option("cloudFiles.inferColumnTypes", "false")      # bronze keeps text
                  .option("header", "true"))
    else:
        reader = spark.readStream.format("csv").option("header", "true").schema(BRONZE_SCHEMA)
    rows = (reader.load(LANDING)
            .withColumn("_source_file", F.col("_metadata.file_name"))
            .withColumn("_ingested_at", F.current_timestamp()))
    query = (rows.writeStream.format("delta")
             .option("checkpointLocation", CHECKPOINT)
             .trigger(availableNow=True)
             .toTable(T("bronze_orders")))
    query.awaitTermination()
    return spark.table(T("bronze_orders")).count()


print("bronze rows:", ingest_bronze())
'''),
    code(f'''
check("bronze holds every row of day 1", spark.table(T("bronze_orders")).count() == {EXP["bronze_rows_day1"]},
      "expected {EXP["bronze_rows_day1"]} rows. Did the cell above run without errors?")
'''),
    md("""
## Step 3: day 2's file arrives

Run **the same function** again. Because the checkpoint remembers day 1's file, only day 2's file is read.

Day 2 is messy on purpose. It has duplicates, updates to day-1 orders, rows that break the rules and an order for a product nobody knows. **Bronze takes it all, unchanged.** Fixing it is silver's job (lab 2).
"""),
    code('''
arrive(2)
print("bronze rows:", ingest_bronze())
spark.table(T("bronze_orders")).groupBy("_source_file").count().orderBy("_source_file").show(truncate=False)
'''),
    code(f'''
by_file = {{r["_source_file"]: r["count"] for r in spark.table(T("bronze_orders")).groupBy("_source_file").count().collect()}}
check("day 1 was not loaded twice", by_file.get("orders_2026-11-01.csv") == {EXP["bronze_rows_day1"]},
      "if day 1 shows 80 rows, the checkpoint was lost between runs")
check("bronze now holds both days", spark.table(T("bronze_orders")).count() == {EXP["bronze_rows_total"]}, "expected {EXP["bronze_rows_total"]} rows")
'''),
    md("""
## Step 4: run again with nothing new

A retry, a scheduler hiccup or a curious colleague might run the job again. Nothing new has arrived, so nothing should change.
"""),
    code(f'''
check("a rerun with no new files adds nothing", ingest_bronze() == {EXP["bronze_rows_total"]}, "the checkpoint should make reruns safe")
'''),
    md("""
## What you learned

- Bronze keeps raw text plus "where from, when". You can always replay from it.
- **The checkpoint is what makes loading exactly-once true.** Lose it and every file is loaded again.
- `availableNow` turns a stream into a safe, repeatable batch job.

**Break it (optional):** run the "Start fresh" cell but delete only the checkpoint, not the table, then run step 2. Count the rows. You've just doubled bronze. That's the same failure shown in scenario 3 of the [sources-to-gold simulator](https://cleandataengineering.ai/learn/data-platform-sim/).

**Next:** Lab 2, bronze to silver.
"""),
]

# ------------------------------------------------------------------ Lab 2
lab2 = [
    header(2, "02_bronze_to_silver", "Clean bronze into silver, safely", 30,
           "turn raw bronze rows into one trusted row per order: typed, checked, de-duplicated, with bad rows kept aside with a reason, and safe to rerun.",
           "1. Give every column its real type without crashing on bad values.\n2. Send rows that break the rules to a quarantine table, with the reason.\n"
           "3. Keep only the latest version of each order.\n4. MERGE into `silver_orders`, then prove a rerun changes nothing, and see what INSERT would have done."),
    code(SETUP),
    code(CATCH_UP),
    code('''
catch_up("bronze")
for t in ("silver_orders", "silver_orders_quarantine", "naive_silver_orders"):
    spark.sql(f"DROP TABLE IF EXISTS {T(t)}")
bronze = spark.table(T("bronze_orders"))
print("bronze rows:", bronze.count())
'''),
    md("""
## Step 1: types, without crashing

`CAST('abc' AS INT)` fails the whole job when ANSI mode is on, as it is on Databricks serverless. `try_cast` and `try_to_timestamp` return **NULL** for a bad value instead. Then we can *see* the bad value and decide what to do with it.
"""),
    code('''
typed = bronze.select(
    "order_id", "customer_id", "product_id", "status", "_source_file",
    F.expr("try_cast(quantity AS INT)").alias("quantity"),
    F.expr("try_to_timestamp(order_ts, 'yyyy-MM-dd HH:mm:ss')").alias("order_ts"),
    F.expr("try_to_timestamp(updated_at, 'yyyy-MM-dd HH:mm:ss')").alias("updated_at"),
    F.col("quantity").alias("quantity_raw"))
typed.filter("quantity IS NULL OR order_ts IS NULL").show(truncate=False)
'''),
    md("""
## Step 2: rules, and a quarantine

Each rule gives a plain reason. Good rows go on. Bad rows go to `silver_orders_quarantine` **with their reason**, so someone can fix the source. They aren't silently dropped.
"""),
    code('''
reason = (F.when(F.col("quantity").isNull(), "quantity is not a number")
           .when(F.col("quantity") <= 0, "quantity must be positive")
           .when(F.col("customer_id").isNull() | (F.trim("customer_id") == ""), "missing customer")
           .when(F.col("order_ts").isNull(), "order date is not a real date"))
checked = typed.withColumn("reject_reason", reason)
good = checked.filter("reject_reason IS NULL").drop("reject_reason", "quantity_raw")
bad = checked.filter("reject_reason IS NOT NULL")
bad.write.format("delta").mode("overwrite").saveAsTable(T("silver_orders_quarantine"))
spark.table(T("silver_orders_quarantine")).select("order_id", "quantity_raw", "customer_id", "reject_reason").show(truncate=False)
'''),
    code(f'''
check("four rows are quarantined, each with a reason",
      spark.table(T("silver_orders_quarantine")).filter("reject_reason IS NOT NULL").count() == {EXP["quarantine_rows"]},
      "check each rule: negative quantity, text quantity, missing customer, impossible date")
'''),
    md("""
## Step 3: one row per order, the latest version

Day 2 re-sent some orders (exact duplicates) and updated two day-1 orders to `cancelled`. For each `order_id`, keep the row with the latest `updated_at`.
"""),
    code('''
w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
latest = good.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn", "_source_file")
print("good rows:", good.count(), "-> one per order:", latest.count())
'''),
    md("""
## Step 4: MERGE, not INSERT

`MERGE` matches on the key. A new order is inserted. A known order is updated **only if the incoming row is newer**. Run it twice and the result is the same. That property is called *idempotent*.
"""),
    code('''
spark.sql(f"""CREATE TABLE IF NOT EXISTS {T('silver_orders')}
    (order_id STRING, customer_id STRING, product_id STRING, status STRING, quantity INT, order_ts TIMESTAMP, updated_at TIMESTAMP)
    USING DELTA""")
latest.createOrReplaceTempView("incoming_orders")


def merge_silver():
    spark.sql(f"""
        MERGE INTO {T('silver_orders')} t
        USING incoming_orders s ON t.order_id = s.order_id
        WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    return spark.table(T("silver_orders")).count()


print("silver rows after first MERGE:", merge_silver())
print("silver rows after second MERGE:", merge_silver())
'''),
    code(f'''
s = spark.table(T("silver_orders"))
check("one row per order", s.count() == s.select("order_id").distinct().count() == {EXP["silver_orders"]}, "expected {EXP["silver_orders"]} distinct orders")
check("the two day-2 cancellations won", s.filter("status = 'cancelled'").count() == {EXP["silver_cancelled"]}, "the newer updated_at must win")
check("a rerun changed nothing", merge_silver() == {EXP["silver_orders"]}, "MERGE on order_id should be idempotent")
'''),
    md("""
## See what INSERT would have done

Append the same rows twice into a scratch table. This is the classic "revenue doubled overnight" incident.
"""),
    code(f'''
for _ in range(2):
    latest.write.format("delta").mode("append").saveAsTable(T("naive_silver_orders"))
n = spark.table(T("naive_silver_orders")).count()
print("naive table rows:", n)
check("INSERT twice doubles the data (this is the bug MERGE prevents)", n == 2 * {EXP["silver_orders"]}, "")
spark.sql(f"DROP TABLE IF EXISTS {{T('naive_silver_orders')}}")
'''),
    md("""
## What you learned

- `try_` functions turn crashes into visible NULLs you can handle.
- **Quarantine with a reason** beats silently dropping rows: the source team can fix them.
- Latest-version-wins de-duplication needs a reliable `updated_at`.
- **MERGE on the business key makes reruns safe. INSERT makes them dangerous.**

**On Databricks, next step:** the same rules can be written as *expectations* in a Lakeflow Declarative Pipeline, for example `@dp.expect_or_drop("positive quantity", "quantity > 0")`. See [Data quality, recorded](https://cleandataengineering.ai/learn/data-platform-sim/data-quality/).

**Next:** Lab 3, silver to gold.
"""),
]

# ------------------------------------------------------------------ Lab 3
lab3 = [
    header(3, "03_silver_to_gold", "Model silver into a gold star schema", 30,
           "build the tables a dashboard reads: two dimensions, one fact table and a daily summary, where every number adds up and no row points at nothing.",
           "1. Build `dim_customer` and `dim_product`, each with an \"Unknown\" row.\n2. Build `fact_sales` from placed orders, pointing unknown products at the Unknown row.\n"
           "3. Build `gold_daily_revenue` for the dashboard.\n4. Prove the totals reconcile and every key has a match."),
    code(SETUP),
    code(CATCH_UP),
    code(GOLD),
    code('''
catch_up("silver")
for t in ("dim_customer", "dim_product", "fact_sales", "gold_daily_revenue"):
    spark.sql(f"DROP TABLE IF EXISTS {T(t)}")
print("silver orders:", spark.table(T("silver_orders")).count())
'''),
    md("""
## Why a star schema

Dashboards ask the same few questions: revenue by day, by product category, by city. A **fact table** holds one row per event (a sale) with numbers you add up. **Dimension tables** hold the descriptions you group by. Joins are simple and fast, and every report gets the same answer.

**The "Unknown" row:** order `O0085` is for product `P99`, which the catalogue doesn't have. If we dropped it, revenue reports would silently lose a sale. If we kept `P99`, the join would lose it anyway. So it points at an `UNKNOWN` product row: the sale stays visible and countable, and the gap is easy to find.

Open the `build_gold()` cell above and read it before running. It's about 25 lines.
"""),
    code('''
build_gold()
spark.table(T("gold_daily_revenue")).orderBy("order_date", "category").show()
'''),
    code(f'''
fact = spark.table(T("fact_sales"))
placed = spark.table(T("silver_orders")).filter("status = 'placed'").count()
check("every placed order is in the fact table", fact.count() == placed, "fact_sales should have one row per placed order")
check("the unknown product is kept, not dropped", fact.filter("product_id = 'UNKNOWN'").count() == {EXP["orphan_orders"]},
      "order O0085 (product P99) should point at the UNKNOWN product")
total = float(fact.agg(F.sum("revenue")).first()[0])
check("revenue reconciles to the cent", round(total, 2) == {EXP["gold_revenue_placed"]}, "expected {EXP["gold_revenue_placed"]}")
orphans = fact.join(spark.table(T("dim_product")), "product_id", "left_anti").count() + \\
          fact.join(spark.table(T("dim_customer")), "customer_id", "left_anti").count()
check("every fact row has a matching dimension row", orphans == 0, "look for keys missing from a dimension")
daily = float(spark.table(T("gold_daily_revenue")).agg(F.sum("revenue")).first()[0])
check("the dashboard table adds up to the fact table", round(daily, 2) == round(total, 2), "gold_daily_revenue must not lose or double rows")
'''),
    md("""
## Ask the gold layer a question

This is what an analyst or a dashboard does. Change the query: revenue by city, or the top 3 products.
"""),
    code('''
spark.sql(f"""
    SELECT c.city, COUNT(*) AS orders, SUM(f.revenue) AS revenue
    FROM {T('fact_sales')} f JOIN {T('dim_customer')} c ON f.customer_id = c.customer_id
    GROUP BY c.city ORDER BY revenue DESC""").show()
'''),
    md("""
## What you learned

- Facts hold events and numbers. Dimensions hold the words you group by.
- **Unknown rows keep data visible** instead of losing it in a join.
- Reconciliation checks (totals match, no orphans) are the cheapest insurance in data engineering.

**Go deeper:** [Gold data modelling](https://cleandataengineering.ai/learn/gold-data-modelling/) · [Silver to gold](https://cleandataengineering.ai/learn/silver-to-gold/) · [Metric views](https://cleandataengineering.ai/learn/metric-views/)

**Next:** Lab 4, keeping tables fast and cheap.
"""),
]

# ------------------------------------------------------------------ Lab 4
lab4 = [
    header(4, "04_maintenance_and_cost", "Keep Delta tables fast and cheap", 25,
           "see the small-files problem with your own eyes, fix it with OPTIMIZE, use the table's history, and know what drives the bill.",
           "1. Create a table the bad way: many tiny writes.\n2. Count its files, then compact them with OPTIMIZE.\n"
           "3. Read the table's history and travel back in time.\n4. See what VACUUM would delete, and why it waits 7 days."),
    code(SETUP),
    code(CATCH_UP),
    code(GOLD),
    code('''
catch_up("gold")
spark.sql(f"DROP TABLE IF EXISTS {T('fact_sales_small')}")
fact = spark.table(T("fact_sales"))
print("fact rows:", fact.count())
'''),
    md("""
## Step 1: make small files on purpose

Streaming jobs, frequent small batches and over-partitioned writes all leave **many tiny files**. Every query has to list, open and read each one. At scale that's the hidden cost: slower queries and more compute time on the bill.

We'll write the same 79 rows in 10 small appends of 8 pieces each.
"""),
    code('''
for i in range(10):
    fact.repartition(8).write.format("delta").mode("append").saveAsTable(T("fact_sales_small"))


def num_files(t):
    return spark.sql(f"DESCRIBE DETAIL {T(t)}").first()["numFiles"]


before = num_files("fact_sales_small")
print("files before OPTIMIZE:", before)
'''),
    md("""
## Step 2: OPTIMIZE

`OPTIMIZE` rewrites many small files into a few large ones. The old files stay on disk, but the table stops using them. On Databricks, *predictive optimization* can run this for you on Unity Catalog managed tables.
"""),
    code('''
spark.sql(f"OPTIMIZE {T('fact_sales_small')}").select("metrics.numFilesAdded", "metrics.numFilesRemoved").show()
after = num_files("fact_sales_small")
print("files after OPTIMIZE:", after)
'''),
    code('''
check("OPTIMIZE cut the file count sharply", after * 5 <= before, f"before {before}, after {after}")
check("no rows were lost", spark.table(T("fact_sales_small")).count() == 10 * fact.count(), "compaction must not change the data")
'''),
    md("""
## Step 3: history and time travel

Every write is a new **version** in the Delta log. You can see who changed what, and read any old version. That's how you investigate "the numbers changed yesterday".
"""),
    code('''
hist = spark.sql(f"DESCRIBE HISTORY {T('fact_sales_small')}").select("version", "operation").orderBy("version")
hist.show()
v0 = spark.sql(f"SELECT COUNT(*) AS n FROM {T('fact_sales_small')} VERSION AS OF 0").first()["n"]
print("rows at version 0:", v0)
'''),
    code('''
check("the last operation was OPTIMIZE", hist.orderBy(F.col("version").desc()).first()["operation"] == "OPTIMIZE", "look at DESCRIBE HISTORY")
check("version 0 held one batch", v0 == fact.count(), "the first append wrote one copy of the fact table")
'''),
    md("""
## Step 4: VACUUM, and why it waits

The small files that OPTIMIZE replaced are still on disk. They're what time travel reads. `VACUUM` deletes files the table no longer needs **and that are older than the retention period (7 days by default)**. A shorter period can break readers that are still running and removes your ability to time travel.

`DRY RUN` shows what would be deleted without deleting anything. Today that's nothing, because every file is minutes old. That's the safety net working.
"""),
    code('''
spark.sql(f"VACUUM {T('fact_sales_small')} DRY RUN").show(truncate=False)
'''),
    md("""
## What drives the bill

| Lever | Why it costs | What to do |
|---|---|---|
| Many small files | Every query lists and opens each file | Compact (OPTIMIZE or predictive optimization), and write fewer, bigger batches |
| Compute left running | You pay while it waits | Serverless or job compute that stops when the job ends |
| Reading more than needed | Full scans of big tables | Filter early; use liquid clustering on columns you filter by |
| Reprocessing everything | Rebuilding history each night | Incremental loads (lab 1) and MERGE (lab 2) |

Try the cost questions in [Databricks compute and cost](https://cleandataengineering.ai/learn/databricks-compute/), and watch these effects measured in the [performance simulator](https://cleandataengineering.ai/learn/data-platform-sim/performance/).
"""),
    code('''
spark.sql(f"DROP TABLE IF EXISTS {T('fact_sales_small')}")
print("scratch table removed")
'''),
    md("""
## What you learned

- Small files are a performance *and* a cost problem. OPTIMIZE fixes them.
- The Delta log gives you history and time travel for free, until VACUUM removes old files.
- **Most of the bill comes from compute time, and most wasted compute comes from reading too much, too often.**

**You've finished the practicals.** Go back to the module page for the scenarios and the quiz.
"""),
]


def write(name, cells):
    nb = {"cells": cells, "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
                                        "language_info": {"name": "python"}}, "nbformat": 4, "nbformat_minor": 5}
    (ROOT / "labs").mkdir(exist_ok=True)
    for i, c in enumerate(nb["cells"]):
        c["id"] = f"c{i:02d}"
    (ROOT / "labs" / f"{name}.ipynb").write_text(json.dumps(nb, indent=1) + "\n")
    print("wrote labs/" + name + ".ipynb")



if __name__ == "__main__":
    write("01_land_to_bronze", lab1)
    write("02_bronze_to_silver", lab2)
    write("03_silver_to_gold", lab3)
    write("04_maintenance_and_cost", lab4)
