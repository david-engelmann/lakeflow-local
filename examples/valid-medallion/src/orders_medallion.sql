-- Bronze ingestion from external Unity Catalog table
CREATE OR REFRESH STREAMING TABLE bronze_orders
TBLPROPERTIES ('layer' = 'bronze')
AS
SELECT order_id, customer_id, amount, status
FROM catalog.raw.raw_orders;

-- Silver cleansing using Databricks Pipe Syntax (|>)
CREATE OR REFRESH MATERIALIZED VIEW silver_orders (
  CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION DROP ROW
)
TBLPROPERTIES ('layer' = 'silver')
AS
FROM LIVE.bronze_orders
|> WHERE status IN ('PAID', 'SHIPPED')
|> SELECT order_id, customer_id, amount, status;

-- Gold revenue aggregation
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_revenue (
  CONSTRAINT non_negative_revenue EXPECT (total_revenue >= 0) ON VIOLATION FAIL UPDATE
)
TBLPROPERTIES ('layer' = 'gold')
AS
SELECT customer_id, SUM(amount) AS total_revenue
FROM LIVE.silver_orders
GROUP BY customer_id;
