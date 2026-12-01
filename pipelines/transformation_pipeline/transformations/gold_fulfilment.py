"""
Gold — gold_fulfillment_health: fulfilment SLA compliance.

Answers: Are promised delivery window actually hit?

Honest scope note, decided before building this: our schema has no
warehouse_id on orders, so there is no clean join from an order to "the
specific inventory that fulfilled it." Rather than fake a precise join that
the schema doesn't actually support, this table is scoped as an order-timing
SLA metric — order date to delivered date, against a defined promise window.
Inventory is deliberately not joined here; correlating regional stockouts with
delayed orders is a separate, aggregate-level analysis, not a per-order join.

updated_at is used as a proxy for the delivery timestamp — per the schema
document, it's "last status change," so for an order currently in delivered
status, updated_at approximates when delivery happened. This is a documented
simplification, not a precise delivery-event timestamp.

"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, date_diff, to_date, round, sum as _sum, count, when, filter

@dp.materialized_view(
    name = "gold_fulfillment_health",
    comment = "Order fulfillment SLA compliance by day and region"
    "Order-timing metric only; not joined to inventory (orders has no warehouse_id)."
)
def gold_fulfilment_health():
    SLA_DAYS = 5
    current_orders = spark.read.table("silver_orders").filter(col("__END_AT").isNull())

    delivered_orders = (
        current_orders
            .filter(col("order_status") == "delivered")
            .withColumn("days_to_deliver", date_diff(to_date(col("updated_at")), to_date(col("order_date"))))
            .withColumn("within_sla", col("days_to_deliver") <= SLA_DAYS)
    )

    return (
        delivered_orders
            .groupBy(
                to_date(col("order_date")).alias("order_date"),
                col("shipping_state").alias("region")
            )
            .agg(
                count("order_id").alias("delivered_orders"),
                _sum(when(col("within_sla"), 1).otherwise(0)).alias("within_sla")
            )
            .withColumn("compliance_rate", round(((col("within_sla") / col("delivered_orders")) * 100), 2))
    )