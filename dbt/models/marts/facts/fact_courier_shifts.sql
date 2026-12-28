-- Grain: one shift_id. Time and estimated base cost belong to shift, not each order.
SELECT shift_id,courier_id,LOWER(city) AS shift_city_key,vehicle_type,
    CAST(shift_start_ts AS DATE) AS shift_start_date,CAST(shift_end_ts AS DATE) AS shift_end_date,
    shift_start_ts,shift_end_ts,base_hourly_rate,peak_bonus_per_order,
    scheduled_seconds,scheduled_base_cost,shift_cost_status,overlapping_shift_count,
    allocated_seconds,allocated_base_cost,unallocated_seconds,unallocated_capacity_cost,observed_allocation_ratio
FROM {{ ref('int_courier_capacity_costs') }}
