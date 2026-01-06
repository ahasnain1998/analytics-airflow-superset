-- 1. On-Time Delivery Rate
SELECT
  COUNT(CASE WHEN status = 'ON_TIME' THEN 1 END) * 1.0 / COUNT(*) AS on_time_rate
FROM fact_deliveries;

-- 2. Average Delivery Lead Time (in minutes)
SELECT
  AVG(
    (julianday(delivery_time) - julianday(dispatch_time)) * 24 * 60
  ) AS avg_delivery_minutes
FROM fact_deliveries
WHERE delivery_time IS NOT NULL;

-- 3. Late Deliveries by Hub
SELECT
  o.hub_id,
  COUNT(*) AS late_deliveries
FROM fact_deliveries d
JOIN fact_orders o ON d.order_id = o.order_id
WHERE d.status = 'LATE'
GROUP BY o.hub_id;

-- 4. Daily Demand per Hub
SELECT
  DATE(order_time) AS order_date,
  hub_id,
  SUM(quantity) AS total_units_ordered
FROM fact_orders
GROUP BY order_date, hub_id;

-- 5. Low Stock Risk
SELECT
  snapshot_date,
  hub_id,
  item_id,
  closing_stock
FROM fact_inventory
WHERE closing_stock <= 20;
