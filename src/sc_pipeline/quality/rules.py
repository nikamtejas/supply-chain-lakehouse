"""Declarative data quality rules.

Each rule is a Spark SQL expression that must evaluate to true for a valid row.
NULL results count as failures. Severity "error" sends the row to quarantine,
"warn" only gets reported.
"""
from __future__ import annotations

from dataclasses import dataclass

ERROR = "error"
WARN = "warn"


@dataclass(frozen=True)
class Rule:
    name: str
    expression: str
    severity: str = ERROR
    description: str = ""


SILVER_SHIPMENT_RULES: list[Rule] = [
    Rule("shipment_id_not_null", "shipment_id IS NOT NULL", ERROR, "Every line needs a key"),
    Rule("vendor_not_null", "vendor IS NOT NULL", ERROR, "Vendor is required for KPIs"),
    Rule("country_not_null", "country IS NOT NULL", ERROR, "Destination country is required"),
    Rule("quantity_positive", "line_item_quantity > 0", ERROR, "Quantity must be > 0"),
    Rule(
        "scheduled_date_present",
        "scheduled_delivery_date IS NOT NULL",
        ERROR,
        "Needed for on-time delivery KPI",
    ),
    Rule("unit_price_non_negative", "unit_price >= 0", WARN),
    Rule("weight_captured", "weight_kg IS NOT NULL", WARN, "Weight given as text in source"),
    Rule("freight_cost_captured", "freight_cost_usd IS NOT NULL", WARN),
    Rule("delivered_date_present", "delivered_date IS NOT NULL", WARN),
    Rule(
        "delivery_after_po",
        "po_sent_date IS NULL OR delivered_date IS NULL OR delivered_date >= po_sent_date",
        WARN,
        "Delivery cannot happen before the PO was sent",
    ),
    Rule(
        "delay_plausible",
        "delay_days IS NULL OR delay_days BETWEEN -365 AND 365",
        WARN,
        "Delays above one year usually mean a date typo",
    ),
]
