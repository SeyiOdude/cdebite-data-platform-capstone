SELECT
    NULLIF(TRIM(ticket_id), '') AS ticket_id,
    NULLIF(TRIM(order_id), '') AS order_id,
    NULLIF(TRIM(reason), '') AS reason,
    LOWER(NULLIF(TRIM(status), '')) AS status,
    TRY_CAST(NULLIF(TRIM(created_at), '') AS timestamp) AS created_at,
    TRY_CAST(NULLIF(TRIM(refund_amount), '') AS decimal(18,4)) AS refund_amount
FROM {{ source('google_sheets', 'support_refunds_disputes') }}
