from pyspark.sql import SparkSession

def compute_daily_revenue():
    spark = SparkSession.getActiveSession()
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