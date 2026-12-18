#!/usr/bin/env python3
"""
Generate a larger SYNTHETIC dataset for the benchmark run.

Same schema as sample_input/ (customers.csv, materials.csv,
sales_orders.csv), ~10,000 rows in total, with a planted defect rate of
roughly 5-10% (duplicates, invalid emails, missing mandatory fields,
non-positive prices/quantities, orphan references) so the validation
stage has real work to do. Seeded RNG: the dataset is reproducible.

All data is synthetic. No client data is used.

Usage:
    python3 benchmark/generate_large_sample.py [output_dir]
Defaults: output_dir = benchmark/large_input/
"""

import csv
import os
import random
import sys

SEED = 20261127
N_CUSTOMERS = 3000
N_MATERIALS = 2000
N_ORDERS = 5000

SALES_ORGS = ["1000", "2000", "3000", "4000"]
PLANTS = ["1000", "2000", "3000", "4000"]
COUNTRIES = ["US", "DE", "GB", "IN", "CA"]
CURRENCIES = ["USD", "EUR", "GBP"]
MATERIAL_GROUPS = ["RAW", "PACK", "FG", "SEMI"]
COMPANY_A = ["Alpine", "Bayside", "Corelink", "Delta", "Everline", "Fairmont",
             "Global", "Harbor", "Ironpeak", "Juniper", "Keystone", "Lakeside"]
COMPANY_B = ["Retail Group", "Foods Inc", "Distribution", "Hardware Co",
             "Logistics", "Manufacturing", "Supply Co", "Trading"]
PRODUCTS = ["Steel Bracket", "Carton Box", "Finished Widget", "Motor Housing",
            "Valve Assembly", "Cable Harness", "Panel Unit", "Gear Set",
            "Sensor Module", "Pump Kit"]


def write_csv(path, fieldnames, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main(argv):
    rng = random.Random(SEED)
    out_dir = argv[1] if len(argv) > 1 else os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "large_input")

    # ---- customers (clean base) ------------------------------------------
    customers = []
    for i in range(1, N_CUSTOMERS + 1):
        cid = f"C{i:05d}"
        customers.append({
            "customer_id": cid,
            "name": f"{rng.choice(COMPANY_A)} {rng.choice(COMPANY_B)} {i}",
            "sales_org": rng.choice(SALES_ORGS),
            "country": rng.choice(COUNTRIES),
            "email": f"orders{i}@customer{i}.example",
            "credit_limit": str(rng.randrange(10000, 500001, 5000)),
        })
    # defects: ~3% duplicate customer_id rows (copies of earlier rows)
    for idx in rng.sample(range(len(customers)), 90):
        customers[idx] = dict(customers[rng.randrange(0, idx if idx else 1)])
    # ~2% invalid email
    for idx in rng.sample(range(len(customers)), 60):
        customers[idx]["email"] = "not-an-email"
    # ~1.5% missing mandatory field
    for idx in rng.sample(range(len(customers)), 45):
        customers[idx][rng.choice(["name", "sales_org"])] = ""

    # ---- materials (clean base) -------------------------------------------
    materials = []
    for i in range(1, N_MATERIALS + 1):
        mid = f"M{i:05d}"
        materials.append({
            "material_id": mid,
            "description": f"{rng.choice(PRODUCTS)} {i}",
            "plant": rng.choice(PLANTS),
            "material_group": rng.choice(MATERIAL_GROUPS),
            "base_uom": "EA",
            "unit_price": f"{rng.uniform(0.5, 500):.2f}",
            "currency": rng.choice(CURRENCIES),
        })
    # defects: ~3% duplicate (material_id, plant) rows
    for idx in rng.sample(range(len(materials)), 60):
        materials[idx] = dict(materials[rng.randrange(0, idx if idx else 1)])
    # ~2% non-positive / non-numeric price
    for idx in rng.sample(range(len(materials)), 40):
        materials[idx]["unit_price"] = rng.choice(["-1.00", "0", "abc"])
    # ~1.5% missing mandatory field
    for idx in rng.sample(range(len(materials)), 30):
        materials[idx][rng.choice(["material_group", "plant"])] = ""

    # ---- sales orders -------------------------------------------------------
    cust_ids = [c["customer_id"] for c in customers]
    mat_ids = [m["material_id"] for m in materials]
    orders = []
    base_day = 20260101
    for i in range(1, N_ORDERS + 1):
        month = rng.randrange(1, 11)
        day = rng.randrange(1, 29)
        orders.append({
            "order_id": f"SO{i:06d}",
            "customer_id": rng.choice(cust_ids),
            "material_id": rng.choice(mat_ids),
            "sales_org": rng.choice(SALES_ORGS),
            "quantity": str(rng.randrange(1, 5000)),
            "order_date": f"2026-{month:02d}-{day:02d}",
        })
    del base_day
    # defects: ~2% non-positive quantity
    for idx in rng.sample(range(len(orders)), 100):
        orders[idx]["quantity"] = rng.choice(["0", "-5"])
    # ~2% orphan references
    for idx in rng.sample(range(len(orders)), 100):
        if rng.random() < 0.5:
            orders[idx]["customer_id"] = f"C9{rng.randrange(1000, 9999)}"
        else:
            orders[idx]["material_id"] = f"M9{rng.randrange(1000, 9999)}"
    # ~1% missing mandatory field
    for idx in rng.sample(range(len(orders)), 50):
        orders[idx][rng.choice(["customer_id", "material_id", "order_id"])] = ""

    write_csv(os.path.join(out_dir, "customers.csv"),
              ["customer_id", "name", "sales_org", "country", "email",
               "credit_limit"], customers)
    write_csv(os.path.join(out_dir, "materials.csv"),
              ["material_id", "description", "plant", "material_group",
               "base_uom", "unit_price", "currency"], materials)
    write_csv(os.path.join(out_dir, "sales_orders.csv"),
              ["order_id", "customer_id", "material_id", "sales_org",
               "quantity", "order_date"], orders)

    print(f"SYNTHETIC benchmark dataset written to {out_dir}")
    print(f"  customers.csv:    {len(customers)} rows")
    print(f"  materials.csv:    {len(materials)} rows")
    print(f"  sales_orders.csv: {len(orders)} rows")
    print(f"  TOTAL:            {len(customers) + len(materials) + len(orders)} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
