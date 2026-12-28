# Power BI report: Supply Chain Delivery Performance

The report reads the gold layer through a **Databricks SQL warehouse**
(Get Data → Azure Databricks → server hostname + HTTP path, catalog `supply_chain`, schema `gold`).
Import mode with a daily scheduled refresh after the Databricks job (05:00 Europe/Berlin).

## Data model

Star schema, single-direction relationships from dimensions to the fact table:

| From (1)                 | To (*)                              |
|--------------------------|-------------------------------------|
| `dim_vendor[vendor_key]`     | `fact_shipment[vendor_key]`         |
| `dim_material[material_key]` | `fact_shipment[material_key]`       |
| `dim_country[country_key]`   | `fact_shipment[country_key]`        |
| `dim_date[date_key]`         | `fact_shipment[scheduled_date_key]` (active) |
| `dim_date[date_key]`         | `fact_shipment[delivered_date_key]` (inactive) |

`dim_date` is marked as date table. `kpi_vendor_monthly` and `v_dq_latest` are loaded as
standalone tables for the scorecard and data quality pages.

## Measures (DAX)

```dax
Shipment Lines = COUNTROWS ( fact_shipment )

Delivered Lines =
CALCULATE ( [Shipment Lines], NOT ISBLANK ( fact_shipment[delay_days] ) )

On-Time Rate =
DIVIDE (
    CALCULATE ( [Shipment Lines], fact_shipment[is_on_time] = TRUE () ),
    [Delivered Lines]
)

Avg Delay (days) = AVERAGE ( fact_shipment[delay_days] )

Avg Lead Time (days) = AVERAGE ( fact_shipment[lead_time_days] )

Shipment Value (USD) = SUM ( fact_shipment[line_item_value_usd] )

Freight Cost per kg =
VAR lines = FILTER ( fact_shipment,
    NOT ISBLANK ( fact_shipment[freight_cost_usd] ) && fact_shipment[weight_kg] > 0 )
RETURN DIVIDE ( SUMX ( lines, fact_shipment[freight_cost_usd] ), SUMX ( lines, fact_shipment[weight_kg] ) )

On-Time Rate by Delivery Date =
CALCULATE ( [On-Time Rate],
    USERELATIONSHIP ( dim_date[date_key], fact_shipment[delivered_date_key] ) )

On-Time Rate PY =
CALCULATE ( [On-Time Rate], SAMEPERIODLASTYEAR ( dim_date[date] ) )

DQ Checks Failed = CALCULATE ( COUNTROWS ( v_dq_latest ), v_dq_latest[passed] = FALSE () )
```

## Pages

1. **Overview**: KPI cards (lines, value, on-time rate, avg delay), on-time trend by month, map by country.
2. **Vendor scorecard**: vendor table with on-time rate, avg/p90 delay, freight per kg; conditional formatting below 80 % on time.
3. **Materials**: product group × shipment mode matrix, lead time distribution, top items by value.
4. **Late deliveries**: drill-through to shipment lines with delay > 0, filtered by vendor/country/month.
5. **Data quality**: latest result per check, failed rows, pass-rate trend from `dq_results`.
