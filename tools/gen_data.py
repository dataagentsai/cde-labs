"""Make the small, deterministic dataset every lab uses, and print the numbers the check cells expect.

    python3 tools/gen_data.py

Writes data/customers.csv, data/products.csv, data/orders/orders_2026-11-01.csv and orders_2026-11-02.csv,
and data/expected.json. Day 2 carries the problems the labs fix: exact duplicate rows, updates to day-1
orders (a later updated_at), rows that fail validation, and an order for a product the catalogue doesn't know.
"""
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

R = random.Random(42)
OUT = Path(__file__).resolve().parent.parent / "data"
(OUT / "orders").mkdir(parents=True, exist_ok=True)

CITIES = ["Sydney", "Melbourne", "Brisbane", "Perth", "Adelaide"]
customers = [(f"C{i:03d}", f"Customer {i}", CITIES[i % 5], f"2026-0{1 + i % 9}-1{i % 9}") for i in range(1, 21)]
products = [("P01", "Flat white beans", "Coffee", 18.50), ("P02", "Decaf beans", "Coffee", 19.00),
            ("P03", "Chai blend", "Tea", 12.00), ("P04", "Green tea", "Tea", 11.00),
            ("P05", "Keep cup", "Gear", 24.00), ("P06", "Pour-over kit", "Gear", 45.00),
            ("P07", "Oat milk 1L", "Milk", 4.50), ("P08", "Almond milk 1L", "Milk", 4.80)]
HEAD = ["order_id", "customer_id", "product_id", "quantity", "order_ts", "updated_at", "status"]


def ts(day, minute):
    return (datetime(2026, 11, day, 8, 0) + timedelta(minutes=minute)).strftime("%Y-%m-%d %H:%M:%S")


def order(n, day, minute):
    return [f"O{n:04d}", R.choice(customers)[0], R.choice(products)[0], str(R.randint(1, 4)), ts(day, minute), ts(day, minute), "placed"]


day1 = [order(n, 1, n * 7) for n in range(1, 41)]
day2_clean = [order(n, 2, (n - 40) * 7) for n in range(41, 81)]
dups = [list(day2_clean[i]) for i in (3, 10, 25)]                      # sent twice by the source
updates = []
for i in (4, 17):                                                       # day-1 orders cancelled on day 2
    u = list(day1[i]); u[5] = ts(2, 300 + i); u[6] = "cancelled"; updates.append(u)
bad = [["O0081", "C001", "P01", "-1", ts(2, 400), ts(2, 400), "placed"],          # negative quantity
       ["O0082", "C002", "P02", "abc", ts(2, 401), ts(2, 401), "placed"],         # quantity not a number
       ["O0083", "", "P03", "2", ts(2, 402), ts(2, 402), "placed"],               # no customer
       ["O0084", "C004", "P04", "1", "2026-13-45 10:00:00", "2026-13-45 10:00:00", "placed"]]  # impossible date
orphan = [["O0085", "C005", "P99", "2", ts(2, 403), ts(2, 403), "placed"]]          # product not in catalogue
day2 = day2_clean + dups + updates + bad + orphan
R.shuffle(day2)


def write(name, rows, head):
    with open(OUT / name, "w", newline="") as f:
        w = csv.writer(f); w.writerow(head); w.writerows(rows)


write("customers.csv", customers, ["customer_id", "name", "city", "signup_date"])
write("products.csv", [(a, b, c, f"{d:.2f}") for a, b, c, d in products], ["product_id", "name", "category", "unit_price"])
write("orders/orders_2026-11-01.csv", day1, HEAD)
write("orders/orders_2026-11-02.csv", day2, HEAD)

# Expected numbers, worked out here independently of the labs.
price = {p[0]: p[3] for p in products}
latest = {}
for r in day1 + day2_clean + updates + orphan:                          # valid rows only, latest version wins
    if r[0] not in latest or r[5] > latest[r[0]][5]:
        latest[r[0]] = r
placed = [r for r in latest.values() if r[6] == "placed"]
revenue = round(sum(int(r[3]) * price.get(r[2], 0) for r in placed if r[2] in price), 2)
exp = {
    "bronze_rows_day1": len(day1), "bronze_rows_total": len(day1) + len(day2),
    "quarantine_rows": len(bad), "silver_orders": len(latest),
    "silver_cancelled": sum(r[6] == "cancelled" for r in latest.values()),
    "gold_revenue_placed": revenue, "orphan_orders": 1,
    "customers": len(customers), "products": len(products),
}
(OUT / "expected.json").write_text(json.dumps(exp, indent=2) + "\n")
print(json.dumps(exp, indent=2))
