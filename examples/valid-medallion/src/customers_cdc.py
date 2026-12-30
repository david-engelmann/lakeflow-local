from pyspark import pipelines as dp


@dp.table(name="bronze_customers", table_properties={"layer": "bronze"})
def bronze_customers():
    return spark.readStream.table("catalog.raw.customers")


dp.create_streaming_table(
    name="dim_customers",
    table_properties={"layer": "silver", "pii": "true"},
)

dp.create_auto_cdc_flow(
    target="dim_customers",
    source="bronze_customers",
    keys=["customer_id"],
    sequence_by="updated_at",
    stored_as_scd_type=2,
)
