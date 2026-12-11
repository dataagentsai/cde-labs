"""Build the Spark performance labs (labs/spark_*.ipynb).

    python3 tools/build_spark_notebooks.py

Data is generated with spark.range, so nothing is downloaded. Checks look at facts that hold on a laptop and on
Databricks serverless (Photon) alike: whether a plan has a shuffle or a broadcast, partition-size ratios, file
counts and which files a query read. Timings are printed for you to compare, never checked, because they vary.
"""
from build_notebooks import md, code, header, SETUP, write

MOD = "Spark performance, measured"

HELPERS = r'''
# Helpers for this module: generate data, read plans, time things.
import io, time, statistics
from contextlib import redirect_stdout


def plan(df):
    """The query plan as text (what df.explain() prints)."""
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain()
    return buf.getvalue()


def timed(label, action):
    t = time.time(); result = action(); print(f"{label}: {time.time() - t:.2f} s"); return result


def sales_data(n=2_000_000):
    """n orders: order_id, customer_id (1,000 customers), product_id (50 products), amount."""
    return spark.range(0, n).select(F.col("id").alias("order_id"), (F.col("id") % 1000).alias("customer_id"),
                                    (F.col("id") % 50).alias("product_id"), (F.rand(seed=1) * 100).alias("amount"))


sales = sales_data()
print("sales rows:", sales.count())
'''

# ------------------------------------------------------------------ Lab S1
s1 = [
    header(1, "spark_01_read_the_plan", "Read the plan, find the shuffle", 25,
           "read a Spark query plan and tell, before running anything, which steps will move data across the network.",
           "1. Look at the plan of a query with only narrow steps (filter, select).\n2. Look at the plan of a GROUP BY and find the shuffle (`Exchange`).\n"
           "3. Count the shuffles in a query that groups and then sorts.", MOD),
    code(SETUP), code(HELPERS),
    md("""
## Step 1: narrow steps don't shuffle

`filter` and `select` work on each partition where it sits: every row is handled by the task that already holds it. These are **narrow** steps, and they're cheap.
"""),
    code('''
narrow = sales.filter("amount > 50").select("order_id", "amount")
p1 = plan(narrow)
print(p1)
'''),
    code('''
check("a filter and a select need no shuffle", "Exchange" not in p1, "narrow steps should not add an Exchange node")
'''),
    md("""
## Step 2: GROUP BY shuffles

To add up amounts per customer, all of one customer's rows must meet in one task. Spark moves rows across the network so they do: a **shuffle**, shown in the plan as **`Exchange`**. Shuffles are where most Spark time, memory and cost go.
"""),
    code('''
wide = sales.groupBy("customer_id").agg(F.sum("amount").alias("revenue"))
p2 = plan(wide)
print(p2)
'''),
    code('''
check("GROUP BY adds a shuffle (Exchange)", "Exchange" in p2, "look for Exchange in the plan above")
'''),
    md("""
## Step 3: count the shuffles

Group, then sort the result. Sorting a whole result needs a second shuffle (range partitioning), so rows are moved twice. Read the plan and count the `Exchange` lines yourself before running the check.
"""),
    code('''
two = sales.groupBy("customer_id").agg(F.sum("amount").alias("revenue")).orderBy(F.col("revenue").desc())
p3 = plan(two)
print(p3)
shuffles = sum(1 for line in p3.splitlines() if "Exchange" in line and "Reused" not in line)
print("lines with Exchange:", shuffles)
'''),
    code('''
check("group-then-sort shuffles more than group alone",
      sum("Exchange" in l for l in p3.splitlines()) > sum("Exchange" in l for l in p2.splitlines()),
      "the sort adds its own Exchange")
timed("group only", lambda: wide.collect())
timed("group then sort", lambda: two.collect())
'''),
    md("""
## What you learned

- **Narrow** steps (filter, select, withColumn) stay on their partition. **Wide** steps (groupBy, join, distinct, orderBy) shuffle.
- `Exchange` in a plan is a shuffle. Find them before you tune anything.
- On Databricks, Photon names nodes differently (for example `PhotonShuffleExchangeSink`), but "Exchange" is still the word to look for.

**Watch it:** [Spark internals: jobs, stages, tasks, shuffle](https://cleandataengineering.ai/learn/data-platform-sim/spark/). **Next:** Lab 2, joins.
"""),
]

# ------------------------------------------------------------------ Lab S2
s2 = [
    header(2, "spark_02_joins", "Joins: shuffle or broadcast", 25,
           "see the two main ways Spark joins a big table to a small one, read which one a plan uses, and choose on purpose.",
           "1. Join 2 million orders to 50 products with a shuffle join.\n2. Join them again with a broadcast join.\n3. Prove both give the same answer, and compare plans and times.", MOD),
    code(SETUP), code(HELPERS),
    code('''
products = spark.range(0, 50).select(F.col("id").alias("product_id"), (F.col("id") % 5).alias("category"))
print("products:", products.count())
'''),
    md("""
## Step 1: a shuffle join

In a **shuffle join**, both sides are shuffled by the join key so matching rows meet. The `merge` hint asks for this on purpose here. Read the plan: two `Exchange`s, one per side.
"""),
    code('''
shuffle_join = sales.join(products.hint("merge"), "product_id")
ps = plan(shuffle_join)
print(ps)
check("the shuffle join moves data and doesn't broadcast", "Exchange" in ps and "BroadcastHashJoin" not in ps, "look for Exchange and no BroadcastHashJoin")
'''),
    md("""
## Step 2: a broadcast join

When one side is small, Spark can send a **copy of it to every task** (broadcast). The big side then stays where it is: no shuffle of 2 million rows. Spark does this automatically below a size threshold (10 MB by default), and `F.broadcast()` asks for it explicitly.
"""),
    code('''
broadcast_join = sales.join(F.broadcast(products), "product_id")
pb = plan(broadcast_join)
print(pb)
check("the broadcast join broadcasts the small side", "Broadcast" in pb, "look for BroadcastExchange or BroadcastHashJoin")
'''),
    md("""
## Step 3: same answer, different cost
"""),
    code('''
by_cat = lambda j: sorted((r["category"], round(r["revenue"], 2)) for r in j.groupBy("category").agg(F.sum("amount").alias("revenue")).collect())
a = timed("shuffle join", lambda: by_cat(shuffle_join))
b = timed("broadcast join", lambda: by_cat(broadcast_join))
check("both joins give identical revenue per category", a == b, "a join strategy must never change the answer")
'''),
    md("""
## When broadcast goes wrong

- **Too big to broadcast:** every executor holds a full copy. A 2 GB "small" table can crash executors with out-of-memory errors.
- **Spark can't tell it's small:** with no statistics, or a filter Spark can't size, it falls back to a shuffle. Check the plan, then hint.
- **Adaptive query execution (AQE)** can switch a shuffle join to broadcast at runtime when it sees the real size. That's why the plan you see before running can differ from the one that ran.

**Next:** Lab 3, skew.
"""),
]

# ------------------------------------------------------------------ Lab S3
s3 = [
    header(3, "spark_03_skew", "Find and fix data skew", 30,
           "measure skew the way a detector does (biggest partition ÷ median partition), then fix it with salting, and prove the answer didn't change.",
           "1. Make data where one key holds 80% of the rows.\n2. Measure the partition sizes after grouping by key: one huge, the rest tiny.\n"
           "3. Salt the hot key and measure again.\n4. Aggregate in two steps and prove the totals match.", MOD),
    code(SETUP), code(HELPERS),
    code('''
events = spark.range(0, 1_000_000).withColumn(
    "key", F.when(F.col("id") % 10 < 8, F.lit(0)).otherwise(F.col("id") % 1000))     # key 0 holds 80% of rows
events.groupBy("key").count().orderBy(F.col("count").desc()).show(3)


def partition_sizes(df):
    return sorted(r["n"] for r in df.groupBy(F.spark_partition_id().alias("p")).agg(F.count("*").alias("n")).collect())


def skew_ratio(sizes):
    return max(sizes) / statistics.median(sizes)
'''),
    md("""
## Step 1: measure the skew

Grouping or joining by `key` sends every row with the same key to the same partition, and so to the same task. One task gets 800,000 rows while the others get a few thousand. The stage takes as long as its slowest task: that's **skew**.

A common detector rule: **biggest partition ÷ median partition > 5** means skew.
"""),
    code('''
before = partition_sizes(events.repartition(16, "key"))
r1 = skew_ratio(before)
print("partition sizes:", before)
print(f"skew ratio: {r1:.1f}")
check("the data is badly skewed (ratio above 5)", r1 > 5, "one partition should hold most rows")
'''),
    md("""
## Step 2: salt the hot key

**Salting** splits the hot key into many sub-keys by adding a random number (the salt) from 0 to 15. Its rows now spread across tasks. Only the hot key needs salting; the others keep salt 0.
"""),
    code('''
salted = (events.withColumn("salt", F.when(F.col("key") == 0, (F.rand(seed=7) * 16).cast("int")).otherwise(F.lit(0)))
                .withColumn("skey", F.concat_ws("_", "key", "salt")))
after = partition_sizes(salted.repartition(16, "skey"))
r2 = skew_ratio(after)
print("partition sizes:", after)
print(f"skew ratio: {r2:.1f} (was {r1:.1f})")
check("salting cut the skew ratio at least five times", r2 * 5 < r1, f"before {r1:.1f}, after {r2:.1f}")
'''),
    md("""
## Step 3: aggregate in two steps, and prove the answer

With salt, a total per key takes two steps: add up per (key, salt), then add those partial sums per key. The result must equal the simple version.
"""),
    code('''
simple = {r["key"]: r["total"] for r in events.groupBy("key").agg(F.sum("id").alias("total")).collect()}
partial = salted.groupBy("key", "salt").agg(F.sum("id").alias("part"))
two_step = {r["key"]: r["total"] for r in partial.groupBy("key").agg(F.sum("part").alias("total")).collect()}
check("two-step salted totals equal the simple totals", simple == two_step, "the second step must add up the partial sums")
'''),
    md("""
## What you learned

- Skew is **one task doing most of the work**. Spot it with max ÷ median partition size, or in the Spark UI as one task running far longer than the rest.
- **Salting** spreads a hot key. Aggregations then need two steps.
- For skewed **joins**, AQE's skew-join handling (`spark.sql.adaptive.skewJoin.enabled`, on by default in recent Spark) splits big partitions for you. Try it before hand-salting.

**Next:** Lab 4, files and partitions.
"""),
]

# ------------------------------------------------------------------ Lab S4
s4 = [
    header(4, "spark_04_files_and_partitions", "Files and partitions: read less", 25,
           "see how file count and folder layout decide how much a query reads.",
           "1. Write the same data as 200 small files and as 4 larger ones; count and time them.\n"
           "2. Write it partitioned by day, then read one day and prove only that day's files were read.", MOD),
    code(SETUP), code(HELPERS),
    code('''
FILES = f"{BASE}/spark_files"
rm(FILES)


def parquet_files(path):
    return [f for f in os.listdir(path) if f.endswith(".parquet")]
'''),
    md("""
## Step 1: many small files vs a few big ones

Every file costs a listing, an open and some metadata reading, however small it is. Two hundred tiny files are slower to read than four bigger ones holding the same rows. That's the small-files problem again, this time from Spark's side.
"""),
    code('''
sales.repartition(200).write.mode("overwrite").parquet(f"{FILES}/many")
sales.repartition(4).write.mode("overwrite").parquet(f"{FILES}/few")
n_many, n_few = len(parquet_files(f"{FILES}/many")), len(parquet_files(f"{FILES}/few"))
print("files:", n_many, "vs", n_few)
timed("read 200 files", lambda: spark.read.parquet(f"{FILES}/many").agg(F.sum("amount")).collect())
timed("read 4 files", lambda: spark.read.parquet(f"{FILES}/few").agg(F.sum("amount")).collect())
check("the same rows, written two ways", n_many >= 150 and n_few <= 4, f"many={n_many}, few={n_few}")
'''),
    md("""
## Step 2: partition by what you filter on

Writing with `partitionBy("day")` makes one folder per day (`day=0`, `day=1`, …). A query that filters on `day` then **skips the other folders entirely**. That's called partition pruning. Partition by a column you filter on often, and that has few values. Never partition by something like `order_id`.
"""),
    code('''
sales.withColumn("day", F.col("order_id") % 7).write.mode("overwrite").partitionBy("day").parquet(f"{FILES}/by_day")
print(sorted(os.listdir(f"{FILES}/by_day"))[:8])
one_day = spark.read.parquet(f"{FILES}/by_day").filter("day = 3")
read_paths = [r[0] for r in one_day.select(F.col("_metadata.file_path")).distinct().collect()]
print(len(read_paths), "files read, e.g.", read_paths[0])
check("filtering on the partition column reads only that day's files", all("day=3" in p for p in read_paths), "partition pruning should skip other days")
'''),
    md("""
## What you learned

- Fewer, bigger files (roughly 128 MB to 1 GB each) read faster than many tiny ones.
- `partitionBy` on a low-cardinality column you filter on lets Spark skip whole folders.
- On Delta tables, **liquid clustering** gives most of the benefit without fixed folders. See [Keeping Delta tables healthy](https://cleandataengineering.ai/learn/modules/sources-to-gold/healthy-tables/).
- `cache()` helps only when you reuse the same data several times in one session, and Databricks serverless doesn't support it. Prefer writing an intermediate table.

**You've finished the practicals.** Go back to the module page for the scenarios and the quiz.
"""),
    code('''
rm(FILES)
print("lab files removed")
'''),
]

if __name__ == "__main__":
    write("spark_01_read_the_plan", s1)
    write("spark_02_joins", s2)
    write("spark_03_skew", s3)
    write("spark_04_files_and_partitions", s4)
