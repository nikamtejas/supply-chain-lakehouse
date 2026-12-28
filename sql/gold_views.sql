-- Unity Catalog objects on top of the gold Delta tables.
-- Power BI connects to these views through a Databricks SQL warehouse.

CREATE SCHEMA IF NOT EXISTS supply_chain.gold;

CREATE TABLE IF NOT EXISTS supply_chain.gold.fact_shipment
  USING DELTA LOCATION 'abfss://lakehouse@sclakehousedev.dfs.core.windows.net/gold/fact_shipment';
CREATE TABLE IF NOT EXISTS supply_chain.gold.dim_material
  USING DELTA LOCATION 'abfss://lakehouse@sclakehousedev.dfs.core.windows.net/gold/dim_material';
CREATE TABLE IF NOT EXISTS supply_chain.gold.dim_vendor
  USING DELTA LOCATION 'abfss://lakehouse@sclakehousedev.dfs.core.windows.net/gold/dim_vendor';
CREATE TABLE IF NOT EXISTS supply_chain.gold.dim_country
  USING DELTA LOCATION 'abfss://lakehouse@sclakehousedev.dfs.core.windows.net/gold/dim_country';
CREATE TABLE IF NOT EXISTS supply_chain.gold.dim_date
  USING DELTA LOCATION 'abfss://lakehouse@sclakehousedev.dfs.core.windows.net/gold/dim_date';
CREATE TABLE IF NOT EXISTS supply_chain.gold.kpi_vendor_monthly
  USING DELTA LOCATION 'abfss://lakehouse@sclakehousedev.dfs.core.windows.net/gold/kpi_vendor_monthly';
CREATE TABLE IF NOT EXISTS supply_chain.gold.kpi_material_group_monthly
  USING DELTA LOCATION 'abfss://lakehouse@sclakehousedev.dfs.core.windows.net/gold/kpi_material_group_monthly';
CREATE TABLE IF NOT EXISTS supply_chain.gold.dq_results
  USING DELTA LOCATION 'abfss://lakehouse@sclakehousedev.dfs.core.windows.net/ops/dq_results';

-- Denormalized view for ad hoc analysis
CREATE OR REPLACE VIEW supply_chain.gold.v_shipment_lines AS
SELECT
  f.shipment_id,
  f.purchase_order_no,
  v.vendor,
  c.country,
  m.product_group,
  m.sub_classification,
  m.item_description,
  f.shipment_mode,
  f.inco_term,
  d.date AS scheduled_date,
  f.line_item_quantity,
  f.line_item_value_usd,
  f.freight_cost_usd,
  f.weight_kg,
  f.delay_days,
  f.is_on_time,
  f.lead_time_days
FROM supply_chain.gold.fact_shipment f
JOIN supply_chain.gold.dim_vendor   v ON f.vendor_key = v.vendor_key
JOIN supply_chain.gold.dim_country  c ON f.country_key = c.country_key
JOIN supply_chain.gold.dim_material m ON f.material_key = m.material_key
LEFT JOIN supply_chain.gold.dim_date d ON f.scheduled_date_key = d.date_key;

-- Vendors with the worst on-time rate over the last 12 months of data
CREATE OR REPLACE VIEW supply_chain.gold.v_vendor_scorecard AS
SELECT
  vendor,
  SUM(shipment_lines)                                        AS shipment_lines,
  ROUND(SUM(on_time_rate * delivered_lines) / NULLIF(SUM(delivered_lines), 0), 4) AS on_time_rate,
  ROUND(SUM(avg_delay_days * delivered_lines) / NULLIF(SUM(delivered_lines), 0), 2) AS avg_delay_days,
  ROUND(SUM(total_value_usd), 2)                             AS total_value_usd
FROM supply_chain.gold.kpi_vendor_monthly
WHERE month >= add_months((SELECT MAX(month) FROM supply_chain.gold.kpi_vendor_monthly), -11)
GROUP BY vendor;

-- Latest result of every data quality check
CREATE OR REPLACE VIEW supply_chain.gold.v_dq_latest AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY layer, table_name, check_name ORDER BY run_ts DESC) AS rn
  FROM supply_chain.gold.dq_results
) WHERE rn = 1;
