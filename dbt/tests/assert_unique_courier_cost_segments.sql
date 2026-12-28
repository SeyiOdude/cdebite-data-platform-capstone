SELECT courier_id, segment_start
FROM {{ ref('int_courier_order_cost_segments') }}
GROUP BY courier_id, segment_start
HAVING COUNT(*) <> 1
