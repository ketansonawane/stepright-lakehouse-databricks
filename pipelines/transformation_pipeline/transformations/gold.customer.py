"""
Returns current customer records with summary metrics from current orders.

For each customer:
- lifetime_value is the sum of order total_amount values.
- order_count is the count of non-null order_id values.
- last_order_date is the latest order_date.
- days_since_last_order is the calendar-day difference between as_of_date
  and last_order_date.

Customers without current orders are retained, with null order metrics.
This is a descriptive customer profile, not a churn prediction.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum as _sum, count, max as _max, date_diff, current_date, lit, round

@dp.materialized_view(
    name = "gold_customer_summary",
    comment = "Lifetime value, order frequency, and a descriptive churn signal — Marketing's question from requirement."
)
def gold_customer_summary():
    customers_df = spark.read.table("silver_customers")
    orders_df = spark.read.table("silver_orders")

    customers_current = customers_df.filter(col("__END_AT").isNull())
    orders_current = orders_df.filter(col("__END_AT").isNull())

    order_summary = (
                orders_current
                    .groupBy("customer_id")
                    .agg(
                        round(_sum("total_amount"), 2).alias("lifetime_value"),
                        count("order_id").alias("order_count"),
                        _max("order_date").alias("latest_order_date")
                    )
            )

    return (
        customers_current
            .join(order_summary, on="customer_id", how="left")
            .withColumn("days_since_last_order", date_diff(lit(current_date()), col("latest_order_date")))
            .select(
                "customer_id", "first_name", "last_name", "loyalty_tier",
                "lifetime_value", "order_count", "latest_order_date", "days_since_last_order"
            )
    )