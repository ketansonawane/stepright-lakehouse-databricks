"""
Gold — gold_product_performance: pipeline wrapper.

All transformation logic lives in gold_product_logic.py, unit tested directly. 
This file's only job is applying the pipeline decorator and supplying
real table reads.
"""

from pyspark import pipelines as dp
from gold_product_logic import compute_product_performance

@dp.materialized_view(
    name = "gold_product_performance",
    comment = "Top sellers and current stockout risk"
)
def gold_product_performace():
    return compute_product_performance(
        order_items_df = spark.read.table("silver_order_items"),
        inventory_df = spark.read.table("silver_inventory"),
        products_df = spark.read.table("silver_products")
    )