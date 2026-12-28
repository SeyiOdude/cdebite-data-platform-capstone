-- Grain: stage_name. Overall delivery duration overlaps the component stages.
SELECT 'placed_to_preparing' AS stage_name,1 AS stage_sort,'Placement to preparation start' AS stage_label,FALSE AS is_total_stage
UNION ALL SELECT 'preparing_to_pickup',2,'Combined preparation and collection',FALSE
UNION ALL SELECT 'pickup_to_delivery',3,'Courier transit',FALSE
UNION ALL SELECT 'placed_to_delivery',4,'End-to-end delivery',TRUE
