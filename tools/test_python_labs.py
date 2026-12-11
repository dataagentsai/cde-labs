"""Run the Python labs with the exercise cells filled in, to prove every check can pass.

    <python with pandas, duckdb, nbclient, ipykernel> tools/test_python_labs.py [lab ...]

Each entry in SOLVE swaps one starter snippet for a worked answer. Labs run from a fresh folder.
It also runs each lab UNSOLVED and expects it to stop at a TRY AGAIN, so a check can't pass by accident.
"""
import os
import sys
import tempfile
from pathlib import Path

import nbformat
from nbclient import NotebookClient
from nbclient.exceptions import CellExecutionError

ROOT = Path(__file__).resolve().parent.parent

SOLVE = {
 "py_01_read_and_look": [
  ('text_cols = []   # replace with a list of column names, e.g. ["order_id", ...]',
   'text_cols = [c for c in orders.columns if not pd.api.types.is_numeric_dtype(orders[c])]'),
  ('c005 = None   # filter orders where customer_id equals "C005"', 'c005 = orders[orders["customer_id"] == "C005"]'),
  ('by_category = None   # hint: orders.merge(products, on="product_id") gives you unit_price and category',
   'm = orders.merge(products, on="product_id")\nm["revenue"] = m["quantity"] * m["unit_price"]\nby_category = m.groupby("category")["revenue"].sum()'),
 ],
 "py_02_clean_the_mess": [
  ("bad_dates = []   # order_ids whose order_ts is not a real timestamp",
   'bad_dates = raw.loc[pd.to_datetime(raw["order_ts"], errors="coerce").isna(), "order_id"].tolist()'),
  ("dup_ids = []     # order_ids that appear on more than one row (list each id once)",
   'dup_ids = raw.loc[raw["order_id"].duplicated(keep=False), "order_id"].unique().tolist()'),
  ("orphans = []   # order_ids whose product_id is not in products",
   'orphans = raw.loc[~raw["product_id"].isin(products["product_id"]), "order_id"].tolist()'),
  ("    # TODO: keep only the latest version of each order_id (sort by updated_at, then drop duplicates)",
   '    good = good.sort_values("updated_at").drop_duplicates("order_id", keep="last")'),
 ],
 "py_03_sql_from_python": [
  ("SELECT 0 AS revenue   -- replace with a join of good to products, placed orders only",
   "SELECT SUM(g.quantity * p.unit_price) AS revenue FROM good g JOIN products p USING (product_id) WHERE g.status = 'placed'"),
  ("revenue_pd = None",
   'm = good[good["status"] == "placed"].merge(products, on="product_id")\nrevenue_pd = (m["quantity"] * m["unit_price"]).sum()'),
 ],
 "py_04_tests_and_a_pipeline": [
  ("    # TODO 1: an update. The same order_id twice, the second with a later updated_at and status \"cancelled\".\n"
   "    #         Expect 1 good row, 0 quarantined.\n"
   "    # TODO 2: a mixed batch: one clean row, one text quantity, one exact duplicate of the clean row.\n"
   "    #         Expect 1 good row, 1 quarantined.",
   '    ("an update",   [row(), row(updated_at="2026-11-02 09:00:00", status="cancelled")], 1, 0),\n'
   '    ("mixed batch", [row(), row(order_id="T2", quantity="abc"), row()], 1, 1),'),
  ("    # TODO 3: every quarantined row has a non-empty reason\n    # TODO 4: total revenue equals 2822.7 (the shop's till)\n    # TODO 5: no order has a quantity below 1",
   '    "every quarantined row has a reason": (quarantined["reason"] != "").all(),\n'
   '    "revenue matches the till": abs(report.sum() - 2822.7) < 0.01,\n'
   '    "quantities are at least 1": (good["quantity"] >= 1).all(),'),
 ],
}


def output(nb):
    return "".join(o.get("text", "") for c in nb.cells if c.cell_type == "code" for o in c.get("outputs", []))


ok = True
for name in (sys.argv[1:] or SOLVE):
    for solved in (True, False):
        nb = nbformat.read(ROOT / "labs" / f"{name}.ipynb", as_version=4)
        if solved:
            for old, new in SOLVE[name]:
                hit = [c for c in nb.cells if c.cell_type == "code" and old in c.source]
                assert len(hit) == 1, f"{name}: snippet not found exactly once: {old[:60]!r}"
                hit[0].source = hit[0].source.replace(old, new)
        work = Path(tempfile.mkdtemp(dir=os.environ.get("LAB_WORKDIR")))
        (work / "data").symlink_to(ROOT / "data")
        try:
            NotebookClient(nb, kernel_name="python3", timeout=300, resources={"metadata": {"path": str(work)}}).execute()
            res = f"PASSED x{output(nb).count('PASSED')}"
            good = solved                                   # unsolved must NOT run clean
            if not solved:
                res = "ran clean with no answers: a check can pass by accident"
        except CellExecutionError as e:
            failed_check = "TRY AGAIN" in output(nb) or "AssertionError" in str(e)
            res = ("stopped at a check" if failed_check else "ERROR " + str(e)[-700:])
            good = (not solved) and failed_check
        print(("OK   " if good else "FAIL ") + f"{name} [{'solved' if solved else 'unsolved'}] {res}")
        ok &= good
sys.exit(0 if ok else 1)
