-- Intentional DAG cycle (LF101)
CREATE OR REFRESH MATERIALIZED VIEW cycle_a AS
SELECT * FROM LIVE.cycle_b;

CREATE OR REFRESH MATERIALIZED VIEW cycle_b AS
SELECT * FROM LIVE.cycle_a;

-- Missing upstream (LF102) and GoogleSQL-only Pipe operator (LF401)
CREATE OR REFRESH MATERIALIZED VIEW bad_pipe AS
FROM LIVE.missing_bronze
|> RENAME amount AS total_amount;

-- Contradictory expectations (LF202) and dry-run expect_or_fail violation (LF210)
CREATE OR REFRESH MATERIALIZED VIEW gold_orders (
  CONSTRAINT min_amt EXPECT (amount > 100) ON VIOLATION FAIL UPDATE,
  CONSTRAINT max_amt EXPECT (amount < 10) ON VIOLATION DROP ROW
)
TBLPROPERTIES ('layer' = 'gold')
AS
SELECT order_id, amount FROM raw_orders;

-- Broken Auto-CDC (LF300 missing keys, LF301 missing sequence_by, LF302 SCD type 3, LF303 missing target table)
APPLY CHANGES INTO LIVE.unregistered_dim
FROM STREAM(LIVE.missing_src)
STORED AS SCD TYPE 3;
