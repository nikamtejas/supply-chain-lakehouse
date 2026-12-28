"""Create a small CSV in the layout of the public USAID SCMS shipment dataset.

The real file is used on Databricks (see scripts/download_source.py). This sample is
for local runs and tests and deliberately contains dirty rows: duplicates, text in
numeric fields, missing dates and a negative quantity.
"""
from __future__ import annotations

import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path

HEADER = [
    "ID", "Project Code", "PQ #", "PO / SO #", "ASN/DN #", "Country", "Managed By",
    "Fulfill Via", "Vendor INCO Term", "Shipment Mode", "PQ First Sent to Client Date",
    "PO Sent to Vendor Date", "Scheduled Delivery Date", "Delivered to Client Date",
    "Delivery Recorded Date", "Product Group", "Sub Classification", "Vendor",
    "Item Description", "Molecule/Test Type", "Brand", "Dosage", "Dosage Form",
    "Unit of Measure (Per Pack)", "Line Item Quantity", "Line Item Value", "Pack Price",
    "Unit Price", "Manufacturing Site", "First Line Designation", "Weight (Kilograms)",
    "Freight Cost (USD)", "Line Item Insurance (USD)",
]

COUNTRIES = ["Nigeria", "Zambia", "Tanzania", "Kenya", "Uganda", "Mozambique", "Haiti", "Vietnam"]
VENDORS = [
    "SCMS from RDC", "Orgenics, Ltd", "Aurobindo Pharma Limited", "Trinity Biotech, Plc",
    "Abbott GmbH & Co. KG", "Strides Arcolab Limited", "Hetero Labs Limited",
]
PRODUCTS = [
    ("ARV", "Adult", "Lamivudine/Zidovudine 150/300mg, tablets, 60 Tabs", "Generic", "Tablet", 60),
    ("ARV", "Pediatric", "Nevirapine 10mg/ml, oral suspension, 100 ml", "Generic", "Oral suspension", 1),
    ("HRDT", "HIV test", "HIV 1/2, Determine Complete HIV Kit, 100 Tests", "Determine", "Test kit", 100),
    ("HRDT", "HIV test - Ancillary", "HIV, Lancet, Safety, 1 Lancet", "Generic", "Test kit - Ancillary", 1),
    ("ANTM", "Malaria", "Artemether/Lumefantrine 20/120mg, tablets, 24 Tabs", "Coartem", "Tablet", 24),
    ("ACT", "ACT", "Artesunate/Amodiaquine 100/270mg, tablets, 6 Tabs", "Generic", "Tablet", 6),
]
MODES = ["Air", "Truck", "Air Charter", "Ocean"]
INCO = ["EXW", "FCA", "DDP", "CIP", "N/A - From RDC"]


def fmt(d: date) -> str:
    # delivery dates in the source file, e.g. 2-Jun-06
    return f"{d.day}-{d.strftime('%b-%y')}"


def fmt_us(d: date) -> str:
    # PQ / PO dates in the source file, e.g. 6/2/06
    return f"{d.month}/{d.day}/{d.strftime('%y')}"


def make_row(i: int, rng: random.Random) -> list[str]:
    group, sub, desc, brand, form, per_pack = rng.choice(PRODUCTS)
    po_sent = date(2014, 1, 1) + timedelta(days=rng.randint(0, 900))
    scheduled = po_sent + timedelta(days=rng.randint(20, 120))
    delivered = scheduled + timedelta(days=rng.choice([-10, -3, 0, 0, 0, 2, 5, 14, 30]))
    qty = rng.randint(10, 50_000)
    pack_price = round(rng.uniform(1.0, 90.0), 2)
    weight = rng.randint(5, 9_000)
    return [
        str(i), f"{rng.randint(100, 199)}-{rng.choice(['NG', 'ZM', 'TZ', 'KE'])}-T{rng.randint(1, 40):02d}",
        f"FPQ-{rng.randint(1000, 9999)}", f"SCMS-{rng.randint(10000, 99999)}",
        f"ASN-{rng.randint(1000, 9999)}", rng.choice(COUNTRIES), "PMO - US",
        rng.choice(["Direct Drop", "From RDC"]), rng.choice(INCO), rng.choice(MODES),
        fmt_us(po_sent - timedelta(days=rng.randint(5, 40))), fmt_us(po_sent), fmt(scheduled),
        fmt(delivered), fmt(delivered + timedelta(days=rng.randint(0, 3))),
        group, sub, rng.choice(VENDORS), desc, desc.split(",")[0], brand, "", form,
        str(per_pack), str(qty), f"{qty * pack_price:.2f}", f"{pack_price:.2f}",
        f"{pack_price / per_pack:.4f}", "Aurobindo Unit III, India", rng.choice(["Yes", "No"]),
        str(weight), f"{weight * rng.uniform(1.5, 6.0):.2f}", f"{qty * pack_price * 0.0016:.2f}",
    ]


def inject_dirt(rows: list[list[str]], rng: random.Random) -> list[list[str]]:
    col = {name: idx for idx, name in enumerate(HEADER)}
    picks = rng.sample(range(len(rows)), 12)
    rows[picks[0]][col["Weight (Kilograms)"]] = "Weight Captured Separately"
    rows[picks[1]][col["Freight Cost (USD)"]] = "Freight Included in Commodity Cost"
    rows[picks[2]][col["Freight Cost (USD)"]] = f"See ASN-{rng.randint(1000, 9999)} (ID#:{rng.randint(1, 900)})"
    rows[picks[3]][col["Delivered to Client Date"]] = "Date Not Captured"
    rows[picks[4]][col["PO Sent to Vendor Date"]] = "N/A - From RDC"
    rows[picks[5]][col["Line Item Quantity"]] = "-40"
    rows[picks[6]][col["Vendor"]] = ""
    rows[picks[7]][col["Country"]] = ""
    rows[picks[8]][col["Scheduled Delivery Date"]] = "Pre-PQ Process"
    # exact duplicates, as they show up when the same extract is dropped twice
    rows.append(list(rows[picks[9]]))
    rows.append(list(rows[picks[10]]))
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=300)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", default="data/sample/shipments_sample.csv")
    args = parser.parse_args()

    rng = random.Random(args.seed)
    rows = inject_dirt([make_row(i, rng) for i in range(1, args.rows + 1)], rng)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(HEADER)
        writer.writerows(rows)
    print(f"wrote {len(rows)} rows to {out}")


if __name__ == "__main__":
    main()
