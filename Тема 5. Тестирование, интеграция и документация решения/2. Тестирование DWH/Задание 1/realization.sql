WITH diff AS (
    SELECT 
        a.id AS actual_id, 
        e.id AS expected_id
    FROM public_test.dm_settlement_report_actual a
    FULL OUTER JOIN public_test.dm_settlement_report_expected e 
        ON a.restaurant_id = e.restaurant_id
        AND a.restaurant_name = e.restaurant_name
        AND a.settlement_year = e.settlement_year
        AND a.settlement_month = e.settlement_month
        AND a.orders_count = e.orders_count
        AND a.orders_total_sum = e.orders_total_sum
        AND a.orders_bonus_payment_sum = e.orders_bonus_payment_sum
        AND a.orders_bonus_granted_sum = e.orders_bonus_granted_sum
        AND a.order_processing_fee = e.order_processing_fee
        AND a.restaurant_reward_sum = e.restaurant_reward_sum
    WHERE a.id IS NULL OR e.id IS NULL
)

SELECT 
    CURRENT_TIMESTAMP AS test_date_time,
    'test_01' AS test_name,
    (SELECT COUNT(*) = 0 FROM diff) AS test_result;