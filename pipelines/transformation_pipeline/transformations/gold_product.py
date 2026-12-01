"""
Calculate product sales and current stockout risk.

- Sum quantity and line totals by product to calculate units sold and revenue.
- Select the latest inventory snapshot for each product and warehouse.
- Sum available stock across warehouses for each product.
- Keep all products, including those without sales or inventory.
- Treat missing stock as zero; flag stock below the threshold as at risk.

Sales values remain NULL when a product has no matching order items.
The default stockout threshold is 20 and can be overridden.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import sum as _sum, desc, coalesce, col, row_number, lit, round
from pyspark.sql import Window

@dp.materialized_view(
    name = "gold_product_performance",
    comment = "Top sellers and current stockout risk"
)
def gold_product_performace():
    
    stockout_threshold = 20
    order_items_df = spark.read.table("silver_order_items")
    inventory_df = spark.read.table("silver_inventory")
    products_df = spark.read.table("silver_products")

    sales = (
        order_items_df
            .groupBy("product_id")
            .agg(
                _sum("quantity").alias("units_sold"),
                round(_sum("line_total"), 2).alias("revenue")
            )
        )
    
    latest_per_warehouse = (
        inventory_df
            .withColumn("rn", 
                        row_number().over(Window.partitionBy("product_id", "warehouse_id").orderBy(desc("snapshot_date")))
            )
            .filter(col("rn") == 1)
    )
    
    current_stock = (
        latest_per_warehouse
            .groupBy("product_id")
            .agg(
                _sum("quantity_available").alias("current_stock")
            )
    )

    return (
        products_df
            .join(sales, on = "product_id", how = "left")
            .join(current_stock, on = "product_id", how = "left")
            .withColumn("current_stock", coalesce(col("current_stock"), lit(0)))
            .withColumn("stockout_risk", col("current_stock") < stockout_threshold)
            .select("product_id", "product_name", "units_sold", "revenue", "current_stock", "stockout_risk")
    )