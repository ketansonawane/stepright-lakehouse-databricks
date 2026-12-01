"""
Gold — gold_daily_revenue: revenue by day, category, and region.

Revenue definition: gross_revenue, total_discount, and net_revenue are
reported as three separate, clearly labeled columns — not one ambiguous
"total_revenue" that silently picks gross or net. discount_amount lives at the
ORDER grain, not the line-item grain, so net revenue per category requires
proportionally allocating each order's discount across its line items, by each
item's share of that order's subtotal — not just subtracting a flat amount.

silver_orders is SCD Type 2 — filtered to the current row (__END_AT IS NULL)
before anything else, same rule as every Gold read of an SCD Type 2 table.
silver_order_items, silver_products, silver_categories are SCD Type 1 —
already current, no __END_AT column to filter, and silver_order_items itself
is already the quarantine-verified table (line_total already checked in L8).

coalesce(discount_amount, 0): a null discount on a discounted order shouldn't
null out the entire net-revenue calculation for that order's line items.

to_date(col("order_date")): order_date arrives from Silver as a real
TIMESTAMP. This call truncates it down to a date, for "revenue by DAY"
grouping — a normal, permanent part of Gold's job, not a workaround for
anything upstream.
"""

from pyspark import pipelines as dp

@dp.materialized_view(
    name = "gold_daily_revenue",
    comment = "Revenue by day, category, and region — gross, discount, and net reported"
)
def gold_daily_revenue():
    return (
        spark.sql("""
            WITH current_orders AS (
                SELECT * 
                FROM silver_orders 
                WHERE `__END_AT` IS NULL
            ), 
            order_subtotals AS (
                SELECT order_id, sum(line_total) AS order_subtotal
                FROM silver_order_items 
                GROUP BY order_id
            ),
            items_with_discounts AS (
                SELECT 
                    oi.order_id, oi.order_item_id, oi.product_id, oi.line_total, 
                    os.order_subtotal, o.discount_amount, o.order_date, o.shipping_state,
                    COALESCE(discount_amount,0) as discount_per_order,
                    CASE 
                        WHEN os.order_subtotal > 0 THEN ROUND(((oi.line_total / os.order_subtotal) * COALESCE(o.discount_amount,0)), 2) 
                        ELSE 0.0
                END AS discount_per_item
                FROM silver_order_items oi 
                JOIN current_orders o ON o.order_id = oi.order_id
                JOIN order_subtotals os ON os.order_id = oi.order_id
            )
            SELECT TO_DATE(i.order_date) AS revenue_date, 
                c.category_name, 
                i.shipping_state as region,
                ROUND(SUM(i.line_total), 2) AS gross_revenue,
                ROUND(SUM(i.discount_per_item), 2) AS total_discount,
                ROUND((SUM(i.line_total) - SUM(i.discount_per_item)), 2) AS net_revenue
            FROM items_with_discounts i 
            JOIN silver_products p ON i.product_id = p.product_id
            JOIN silver_categories c ON c.category_id = p.category_id
            GROUP BY TO_DATE(i.order_date), c.category_name, i.shipping_state
            ORDER BY TO_DATE(i.order_date), c.category_name, i.shipping_state
            """
        )
    )