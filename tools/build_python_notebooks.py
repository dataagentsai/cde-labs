"""Build the Python for data work labs (labs/py_*.ipynb).

    python3 tools/build_python_notebooks.py

Plain Python, pandas and DuckDB: no Spark, no cluster. They run on Google Colab, on Databricks Free Edition
(any notebook) or on a laptop with Python 3.9+. Data is the coffee shop's CSVs in data/; the expected numbers
are the same ones the other modules check (90 rows in, 4 set aside, 81 orders, revenue 2822.7).
"""
from build_notebooks import md, code, REPO, write

MOD = "Python for data work"


def header(n, slug, title, minutes, goal, steps):
    colab = f"https://colab.research.google.com/github/{REPO}/blob/main/labs/{slug}.ipynb"
    return md(f"""
# Lab {n}: {title}

**Module:** {MOD} · **Level:** Newcomer · **Time:** about {minutes} minutes

**Goal:** {goal}

**You will:**
{steps}

**Where to run it (all free):**
- **Google Colab:** [Open in Colab]({colab}). Nothing to install.
- **Databricks Free Edition:** Workspace → Create → Git folder → paste `https://github.com/{REPO}` → open `labs/{slug}`. Any compute works.
- **Your laptop:** Python 3.9+, then `pip install pandas duckdb jupyter`.

Check cells print **PASSED** or **TRY AGAIN** with a hint. If one fails, read the hint, fix the cell above it, and run again.
""")


SETUP = r'''
# Setup: gets the coffee shop's files and loads the tools. Run this cell first.
import os, shutil, subprocess, sys, urllib.request, importlib.util
for pkg in ("pandas", "duckdb"):
    if importlib.util.find_spec(pkg) is None:
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", pkg])
import pandas as pd
import duckdb

RAW_URL = "https://raw.githubusercontent.com/dataagentsai/cde-labs/main/data"
DATA = os.path.abspath("cde_labs_data")


def fetch(rel):
    """Get one data file: from the cloned repo if it is there, else from GitHub."""
    dst = os.path.join(DATA, rel)
    if not os.path.exists(dst):
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        for local in (os.path.join("data", rel), os.path.join("..", "data", rel)):
            if os.path.exists(local):
                shutil.copy(local, dst)
                break
        else:
            urllib.request.urlretrieve(f"{RAW_URL}/{rel}", dst)
    return dst


for f in ("customers.csv", "products.csv", "orders/orders_2026-11-01.csv", "orders/orders_2026-11-02.csv"):
    fetch(f)
pd.set_option("display.width", 140)
pd.set_option("display.max_columns", 20)


def check(label, ok, hint=""):
    print(("PASSED      " if ok else "TRY AGAIN   ") + label + ("" if ok else "\n            hint: " + hint))
    assert ok, label


print("pandas", pd.__version__, "| duckdb", duckdb.__version__, "| data in", DATA)
'''

# the cleaning rules, used by labs 3 and 4 (the learner writes them in lab 2)
CLEAN_FN = r'''
def clean_orders(raw):
    """Split raw orders (all text) into (good, quarantined). The same rules as Lab 2, as one function."""
    raw = raw.copy()
    qty = pd.to_numeric(raw["quantity"], errors="coerce")
    ts = pd.to_datetime(raw["order_ts"], errors="coerce")
    reasons = pd.Series("", index=raw.index)
    reasons[qty.isna() | (qty <= 0)] = "bad quantity"
    reasons[raw["customer_id"].isna()] = "no customer"
    reasons[ts.isna()] = "bad date"
    bad = reasons != ""
    quarantined = raw[bad].assign(reason=reasons[bad])
    good = raw[~bad].copy()
    good["quantity"] = qty[~bad].astype(int)
    good["order_ts"] = ts[~bad]
    good["updated_at"] = pd.to_datetime(good["updated_at"])
    good = good.sort_values("updated_at").drop_duplicates("order_id", keep="last")
    return good.reset_index(drop=True), quarantined.reset_index(drop=True)
'''

LOAD_RAW = '''
raw = pd.concat([pd.read_csv(f"{DATA}/orders/orders_2026-11-0{d}.csv", dtype=str) for d in (1, 2)], ignore_index=True)
customers = pd.read_csv(f"{DATA}/customers.csv")
products = pd.read_csv(f"{DATA}/products.csv")
'''

# ------------------------------------------------------------------ Lab P1
p1 = [
    header(1, "py_01_read_and_look", "Read a file and look at it", 25,
           "load a CSV into a pandas table (a DataFrame), look at it the way a data engineer does, and answer simple questions.",
           "1. Read the products and one day of orders.\n2. Check shape, column types and the first rows.\n3. Filter and sort.\n4. Count and total with `groupby`."),
    code(SETUP),
    md("""
## Step 1: read a file

`pd.read_csv` turns a file into a **DataFrame**: a table with named columns. Always look before you do anything else.
"""),
    code('''
products = pd.read_csv(f"{DATA}/products.csv")
orders = pd.read_csv(f"{DATA}/orders/orders_2026-11-01.csv")
print(products)
orders.head()
'''),
    code('''
check("products has 8 rows", products.shape[0] == 8, "read products.csv with pd.read_csv")
check("day-1 orders has 40 rows", len(orders) == 40, "read orders_2026-11-01.csv")
'''),
    md("""
## Step 2: look at the shape and the types

`.shape` is (rows, columns). `.dtypes` shows what pandas decided each column is. **Types matter**: a quantity read as text can't be added up.
"""),
    code('''
print(orders.shape)
print(orders.dtypes)
'''),
    md("""
**Your turn.** Which columns did pandas read as numbers, and which as text (shown as `object` or `str`, depending on your pandas version)? Store the list of the column names that are text in `text_cols`.
"""),
    code('''
text_cols = []   # replace with a list of column names, e.g. ["order_id", ...]
'''),
    code('''
expected = {"order_id", "customer_id", "product_id", "order_ts", "updated_at", "status"}
check("text columns found", set(text_cols) == expected,
      "text columns show as object or str in orders.dtypes. quantity is the only number column")
'''),
    md("""
## Step 3: filter and sort

Square brackets with a condition keep the rows where it is true. `sort_values` orders them.
"""),
    code('''
big = orders[orders["quantity"] >= 3]
big.sort_values(["quantity", "order_id"], ascending=[False, True]).head()
'''),
    md("""
**Your turn.** Make `c005` hold every order by customer `C005` (all columns).
"""),
    code('''
c005 = None   # filter orders where customer_id equals "C005"
'''),
    code('''
check("C005 orders found", c005 is not None and len(c005) > 0 and set(c005["customer_id"]) == {"C005"},
      'orders[orders["customer_id"] == "C005"]')
'''),
    md("""
## Step 4: count and total with `groupby`

`groupby` is the pandas version of SQL's `GROUP BY`: split the rows by a column, then count or add up each group.
"""),
    code('''
orders.groupby("product_id")["quantity"].sum().sort_values(ascending=False)
'''),
    md("""
**Your turn.** Join `orders` to `products` and work out revenue (`quantity × unit_price`) per product `category`. Store it as a pandas Series called `by_category` (index = category).
"""),
    code('''
by_category = None   # hint: orders.merge(products, on="product_id") gives you unit_price and category
'''),
    code('''
exp = orders.merge(products, on="product_id").assign(r=lambda d: d["quantity"] * d["unit_price"]).groupby("category")["r"].sum()
ok = by_category is not None and abs(float(by_category.sum()) - float(exp.sum())) < 0.01 and set(by_category.index) == set(exp.index)
check("revenue per category is right", ok, "merge, then multiply quantity by unit_price, then groupby('category')['revenue'].sum()")
'''),
    md("""
## What you learned

- `read_csv`, `.shape`, `.dtypes` and `.head()` are the first four things you do with any file.
- Filtering, sorting, `merge` and `groupby` are the same ideas as SQL's WHERE, ORDER BY, JOIN and GROUP BY.
- **Always check the types**: they decide whether a column can be added up.

Next: Lab 2 handles the messy day.
"""),
]

# ------------------------------------------------------------------ Lab P2
p2 = [
    header(2, "py_02_clean_the_mess", "Clean the mess", 35,
           "find and handle the five kinds of messy rows in day 2, setting bad rows aside with a reason instead of deleting them.",
           "1. Read everything **as text**, exactly as it arrived.\n2. Find duplicates, bad numbers, missing values and impossible dates.\n"
           "3. Split good rows from quarantined rows, with a reason.\n4. Keep the latest version of each order."),
    code(SETUP),
    md("""
## Step 1: read it all as text

If you let pandas guess types, one bad value (`abc` in the quantity column) turns the whole column into text, or silently drops information. Read as text first, then convert on purpose.
"""),
    code(LOAD_RAW + '''
print(raw.shape)
raw.tail(8)
'''),
    code('''
check("90 raw rows from two files", len(raw) == 90, "concatenate both days with dtype=str")
'''),
    md("""
## Step 2: find the problems

The five kinds you meet over and over: **duplicates, wrong types, missing values, impossible dates, broken links.**

`pd.to_numeric(..., errors="coerce")` turns anything that isn't a number into `NaN` instead of crashing. `pd.to_datetime(..., errors="coerce")` does the same for dates.
"""),
    code('''
qty = pd.to_numeric(raw["quantity"], errors="coerce")
print("not a number:", raw.loc[qty.isna(), "order_id"].tolist())
print("zero or negative:", raw.loc[qty <= 0, "order_id"].tolist())
print("no customer:", raw.loc[raw["customer_id"].isna(), "order_id"].tolist())
'''),
    md("""
**Your turn.** Find the order ids with a date that isn't a real date, and the order ids that appear more than once. Store them as plain Python lists of text: `bad_dates` and `dup_ids`.
"""),
    code('''
bad_dates = []   # order_ids whose order_ts is not a real timestamp
dup_ids = []     # order_ids that appear on more than one row (list each id once)
'''),
    code('''
check("bad dates found", sorted(bad_dates) == ["O0084"], 'pd.to_datetime(raw["order_ts"], errors="coerce").isna()')
check("duplicates found", len(set(dup_ids)) == 5 and "O0018" in dup_ids, 'raw["order_id"].duplicated(keep=False), then the unique ids')
'''),
    md("""
Notice two kinds of repeated id: some rows are **exact copies** (a retry), and some are **updates** (O0018 came back on day 2 as `cancelled`). They need the same treatment: keep the **latest** version by `updated_at`.

## Step 3: broken links

An order can name a product we don't sell. Don't delete it: it is real money. Find the orders whose `product_id` isn't in `products`.
"""),
    code('''
products = pd.read_csv(f"{DATA}/products.csv")
orphans = []   # order_ids whose product_id is not in products
'''),
    code('''
check("orphan order found", orphans == ["O0085"], 'raw[~raw["product_id"].isin(products["product_id"])]')
'''),
    md("""
## Step 4: split good from quarantined, then keep the latest

Write the cleaning as one function. Rows with a bad quantity, no customer or a bad date go to `quarantined` **with a reason**. The rest become `good`: typed properly, and de-duplicated by keeping the row with the latest `updated_at` for each `order_id`.
"""),
    code('''
def clean_orders(raw):
    raw = raw.copy()
    qty = pd.to_numeric(raw["quantity"], errors="coerce")
    ts = pd.to_datetime(raw["order_ts"], errors="coerce")
    reasons = pd.Series("", index=raw.index)
    reasons[qty.isna() | (qty <= 0)] = "bad quantity"
    reasons[raw["customer_id"].isna()] = "no customer"
    reasons[ts.isna()] = "bad date"
    bad = reasons != ""
    quarantined = raw[bad].assign(reason=reasons[bad])
    good = raw[~bad].copy()
    good["quantity"] = qty[~bad].astype(int)
    good["order_ts"] = ts[~bad]
    good["updated_at"] = pd.to_datetime(good["updated_at"])
    # TODO: keep only the latest version of each order_id (sort by updated_at, then drop duplicates)
    return good.reset_index(drop=True), quarantined.reset_index(drop=True)


good, quarantined = clean_orders(raw)
print(len(good), "good,", len(quarantined), "quarantined")
quarantined[["order_id", "quantity", "customer_id", "order_ts", "reason"]]
'''),
    code('''
check("4 rows quarantined, each with a reason", len(quarantined) == 4 and (quarantined["reason"] != "").all(),
      "rows with a bad quantity, no customer or a bad date go to quarantine")
check("81 orders after keeping the latest version", len(good) == 81 and good["order_id"].is_unique,
      'add: good = good.sort_values("updated_at").drop_duplicates("order_id", keep="last")')
check("the cancelled updates won", (good["status"] == "cancelled").sum() == 2, "keep='last' after sorting by updated_at keeps the newest version")
check("nothing lost: good + duplicates removed + quarantined = 90", len(good) + len(quarantined) + 5 == len(raw),
      "90 raw rows = 81 orders + 5 repeat rows + 4 quarantined")
'''),
    md("""
## What you learned

- **Read as text, convert on purpose** with `errors="coerce"`.
- Bad rows go to quarantine **with a reason**; they are never silently dropped.
- Duplicates and updates are the same problem: keep the latest version.
- Always be able to say where every row went: 90 = 81 + 5 + 4.

Next: Lab 3 answers questions with SQL, from Python.
"""),
]

# ------------------------------------------------------------------ Lab P3
p3 = [
    header(3, "py_03_sql_from_python", "SQL from Python with DuckDB", 30,
           "run SQL on pandas tables with DuckDB, and know when to reach for SQL and when for pandas.",
           "1. Query a DataFrame with SQL.\n2. Join and aggregate in SQL and get the same revenue as pandas.\n3. Write a table to a Parquet file and query the file directly.\n4. Compare the two styles."),
    code(SETUP),
    code(LOAD_RAW + CLEAN_FN + '''
good, quarantined = clean_orders(raw)
print(len(good), "good orders ready")
'''),
    md("""
## Step 1: SQL on a DataFrame

DuckDB can see any pandas DataFrame in your notebook **by its variable name**, so you can write plain SQL against it. No server, no setup.
"""),
    code('''
duckdb.sql("SELECT status, COUNT(*) AS orders FROM good GROUP BY status ORDER BY orders DESC").df()
'''),
    md("""
## Step 2: join and total

Revenue counts only **placed** orders (cancelled ones don't earn). One order is for a product we don't list (`P99`), so a plain join drops it; that's the *same* answer the other modules reach, and why a `LEFT JOIN` plus a visible "Unknown" row matters.

**Your turn.** Write SQL that gives total revenue (`quantity * unit_price`) for placed orders. Put the single number in `revenue_sql`.
"""),
    code('''
sql = """
SELECT 0 AS revenue   -- replace with a join of good to products, placed orders only
"""
revenue_sql = float(duckdb.sql(sql).fetchall()[0][0])
revenue_sql
'''),
    code('''
check("revenue is 2822.7", abs(revenue_sql - 2822.7) < 0.01,
      "SELECT SUM(g.quantity * p.unit_price) FROM good g JOIN products p USING (product_id) WHERE g.status = 'placed'")
'''),
    md("""
**Your turn.** The same number in pandas, as `revenue_pd`. Two routes to one answer is a good sanity check.
"""),
    code('''
revenue_pd = None
'''),
    code('''
check("pandas gives the same revenue", revenue_pd is not None and abs(float(revenue_pd) - revenue_sql) < 0.01,
      'merge good (status == "placed") with products, multiply, sum')
'''),
    md("""
## Step 3: the orphan, kept visible

A `LEFT JOIN` keeps the order whose product is missing. Use `COALESCE` to label it.
"""),
    code('''
duckdb.sql("""
SELECT COALESCE(p.category, 'Unknown') AS category, COUNT(*) AS orders, SUM(g.quantity * p.unit_price) AS revenue
FROM good g LEFT JOIN products p USING (product_id)
WHERE g.status = 'placed'
GROUP BY 1 ORDER BY 2 DESC
""").df()
'''),
    code('''
unknown_orders = int(duckdb.sql("SELECT COUNT(*) FROM good g LEFT JOIN products p USING (product_id) WHERE p.product_id IS NULL").fetchall()[0][0])
check("exactly one order has an unknown product", unknown_orders == 1, "LEFT JOIN, then WHERE p.product_id IS NULL")
'''),
    md("""
## Step 4: write a file, query the file

Real pipelines hand data to each other as files. **Parquet** is the usual format: compressed, typed, fast. DuckDB can write it and then query the file directly, without loading it first.
"""),
    code('''
os.makedirs("cde_labs_out", exist_ok=True)
duckdb.sql("COPY (SELECT * FROM good) TO 'cde_labs_out/orders_clean.parquet' (FORMAT parquet)")
duckdb.sql("SELECT COUNT(*) AS orders, MIN(order_ts) AS first, MAX(order_ts) AS last FROM 'cde_labs_out/orders_clean.parquet'").df()
'''),
    code('''
n = duckdb.sql("SELECT COUNT(*) FROM 'cde_labs_out/orders_clean.parquet'").fetchall()[0][0]
check("the file holds all 81 orders", n == 81, "COPY (SELECT ...) TO the path writes it; the SELECT reads the file by its path")
'''),
    md("""
## When SQL, when pandas?

| Reach for | When |
|---|---|
| **SQL (DuckDB)** | joins, group-bys and reports: it reads like the question |
| **pandas** | cleaning steps with odd rules, reshaping, quick looks, and anything that needs a loop or a function |
| **Both** | clean in pandas, report in SQL, check one against the other |

## What you learned

- DuckDB queries DataFrames and Parquet files with plain SQL.
- Two different routes to the same total is a cheap, strong check.
- A LEFT JOIN keeps rows with broken links visible instead of losing them.

Next: Lab 4 turns your steps into tests.
"""),
]

# ------------------------------------------------------------------ Lab P4
p4 = [
    header(4, "py_04_tests_and_a_pipeline", "Tests and a tiny pipeline", 35,
           "turn your cleaning steps into functions with tests, so a change that breaks them is caught in seconds.",
           "1. Put the steps in small functions.\n2. Write a table of test cases and run them.\n3. Add reconciliation checks that a real pipeline would run every day.\n4. Run it end to end."),
    code(SETUP),
    md("""
## Why tests

In Lab 2 you checked your work by eye. A pipeline runs without you watching, so the checks have to be code. A **test** is a small input with a known right answer. A good habit: put test cases in a **table** and loop over it, so adding a case is one new line.

Here is the cleaning function from Lab 2, plus a function that builds the report.
"""),
    code(LOAD_RAW + CLEAN_FN + '''

def revenue_by_category(good, products):
    placed = good[good["status"] == "placed"].merge(products, on="product_id", how="left")
    placed["category"] = placed["category"].fillna("Unknown")
    placed["revenue"] = (placed["quantity"] * placed["unit_price"]).fillna(0.0)
    return placed.groupby("category")["revenue"].sum().round(2)
'''),
    md("""
## Step 1: a table of test cases

Each row is one tiny raw input and what should happen to it. Run them all and print a summary. Fill in the two missing cases.
"""),
    code('''
def row(order_id="T1", customer_id="C001", product_id="P01", quantity="2", order_ts="2026-11-01 09:00:00",
        updated_at="2026-11-01 09:00:00", status="placed"):
    return dict(order_id=order_id, customer_id=customer_id, product_id=product_id, quantity=quantity,
                order_ts=order_ts, updated_at=updated_at, status=status)


# name, input rows, expected good count, expected quarantined count
CASES = [
    ("one clean row",          [row()],                                                   1, 0),
    ("text quantity",          [row(quantity="abc")],                                     0, 1),
    ("negative quantity",      [row(quantity="-1")],                                      0, 1),
    ("missing customer",       [row(customer_id=None)],                                   0, 1),
    ("impossible date",        [row(order_ts="2026-13-45 10:00:00")],                     0, 1),
    ("exact duplicate",        [row(), row()],                                            1, 0),
    # TODO 1: an update. The same order_id twice, the second with a later updated_at and status "cancelled".
    #         Expect 1 good row, 0 quarantined.
    # TODO 2: a mixed batch: one clean row, one text quantity, one exact duplicate of the clean row.
    #         Expect 1 good row, 1 quarantined.
]


def run_cases(cases):
    failures = []
    for name, rows, want_good, want_bad in cases:
        good, bad = clean_orders(pd.DataFrame(rows, dtype=str))
        ok = (len(good), len(bad)) == (want_good, want_bad)
        print(("ok   " if ok else "FAIL ") + name + ("" if ok else f"  got {len(good)} good / {len(bad)} quarantined"))
        if not ok:
            failures.append(name)
    return failures


failures = run_cases(CASES)
'''),
    code('''
check("every test case passes", not failures, "read the FAIL lines above")
check("you added the two missing cases", len(CASES) >= 8, "add the update case and the mixed batch to CASES")
'''),
    md("""
Now prove a test can **fail**. A test that can't fail proves nothing. Run the cell below: it breaks the function on purpose (it forgets to drop duplicates) and your cases should catch it.
"""),
    code('''
def clean_without_dedupe(raw):
    raw = raw.copy()
    raw["quantity"] = pd.to_numeric(raw["quantity"], errors="coerce")
    ok = raw["quantity"].notna() & (raw["quantity"] > 0) & raw["customer_id"].notna()
    return raw[ok].reset_index(drop=True), raw[~ok].reset_index(drop=True)


saved = clean_orders
clean_orders = clean_without_dedupe
caught = run_cases(CASES)
clean_orders = saved
print("\\nthe broken version failed", len(caught), "case(s):", caught)
'''),
    code('''
check("the tests catch the broken version", len(caught) >= 2, "a good test suite fails when the code is wrong")
'''),
    md("""
## Step 2: daily checks on the real data

Unit tests check the code. **Reconciliation checks** check the data, every run. Fill in the three that matter most.
"""),
    code('''
good, quarantined = clean_orders(raw)
removed_repeats = len(raw) - len(good) - len(quarantined)
report = revenue_by_category(good, products)

checks = {
    "nothing lost: raw = good + repeats removed + quarantined": len(raw) == len(good) + removed_repeats + len(quarantined),
    "order ids are unique": good["order_id"].is_unique,
    # TODO 3: every quarantined row has a non-empty reason
    # TODO 4: total revenue equals 2822.7 (the shop's till)
    # TODO 5: no order has a quantity below 1
}
for name, ok in checks.items():
    print(("ok   " if ok else "FAIL ") + name)
'''),
    code('''
check("five checks defined", len(checks) == 5, "add the three TODO checks to the dictionary")
check("every check passes", all(checks.values()), "see the FAIL lines above")
'''),
    md("""
## Step 3: run it end to end

A pipeline is just these steps in order, **stopping loudly if a check fails**.
"""),
    code('''
def run_pipeline():
    raw = pd.concat([pd.read_csv(f"{DATA}/orders/orders_2026-11-0{d}.csv", dtype=str) for d in (1, 2)], ignore_index=True)
    products = pd.read_csv(f"{DATA}/products.csv")
    good, quarantined = clean_orders(raw)
    report = revenue_by_category(good, products)
    assert good["order_id"].is_unique, "duplicate order ids in the clean table"
    assert abs(report.sum() - 2822.7) < 0.01, f"revenue {report.sum()} does not match the till"
    os.makedirs("cde_labs_out", exist_ok=True)
    duckdb.sql("COPY (SELECT * FROM good) TO 'cde_labs_out/orders_clean.parquet' (FORMAT parquet)")
    quarantined.to_csv("cde_labs_out/orders_quarantine.csv", index=False)
    return report


result = run_pipeline()
print(result)
'''),
    code('''
check("the pipeline ran and the revenue reconciles", abs(result.sum() - 2822.7) < 0.01, "all three checks must hold")
check("the quarantine file was written", os.path.exists("cde_labs_out/orders_quarantine.csv"), "run_pipeline() writes it")
'''),
    md("""
## What you learned

- Small functions + a **table of test cases** = changes you can trust.
- A test that can't fail proves nothing: break the code on purpose to check.
- Reconciliation checks run on the data every day, and a failing check **stops the pipeline** instead of publishing a wrong number.

**You've finished the practicals.** Go back to the module page for the scenarios and the quiz.
"""),
]

if __name__ == "__main__":
    write("py_01_read_and_look", p1)
    write("py_02_clean_the_mess", p2)
    write("py_03_sql_from_python", p3)
    write("py_04_tests_and_a_pipeline", p4)
