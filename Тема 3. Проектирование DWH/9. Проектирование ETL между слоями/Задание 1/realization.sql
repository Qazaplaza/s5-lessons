INSERT INTO cdm.dm_settlement_report(
	restaurant_id,
	restaurant_name,
	settlement_date,
	orders_count,
	orders_total_sum,
	orders_bonus_payment_sum,
	orders_bonus_granted_sum,
	order_processing_fee, -- 25% от общей суммы заказа
	restaurant_reward_sum -- (общая сумма заказа) - (сумма комиссии) - (сумма оплаты бонусами)
)
SELECT
	dr.restaurant_id,
	dr.restaurant_name,
	dt.date settlement_date,
	COUNT(DISTINCT fps.order_id) orders_count,
	SUM(fps.total_sum) orders_total_sum,
	SUM(fps.bonus_payment) orders_bonus_payment_sum,
	SUM(fps.bonus_grant) orders_bonus_granted_sum,
	SUM(fps.total_sum) * 0.25 order_processing_fee,
	SUM(fps.total_sum) - SUM(fps.total_sum) * 0.25 - SUM(fps.bonus_payment) restaurant_reward_sum
FROM 
	dds.fct_product_sales fps
	JOIN dds.dm_orders t ON fps.order_id = t.id
	JOIN dds.dm_timestamps dt ON t.timestamp_id = dt.id
--	JOIN dds.dm_users du ON t.user_id = du.id
--	JOIN dds.dm_products dp ON fps.product_id = dp.id
	JOIN dds.dm_restaurants dr ON t.restaurant_id = dr.id -- AND dp.restaurant_id = dr.id
WHERE t.order_status = 'CLOSED' -- только закрытые заказы
GROUP BY 
	dr.restaurant_id,
	dr.restaurant_name,
	dt.date
ON CONFLICT (restaurant_id, settlement_date) 
DO UPDATE SET
	orders_count = EXCLUDED.orders_count,
	orders_total_sum = EXCLUDED.orders_total_sum,
	orders_bonus_payment_sum = EXCLUDED.orders_bonus_payment_sum,
	orders_bonus_granted_sum = EXCLUDED.orders_bonus_granted_sum,
	order_processing_fee = EXCLUDED.order_processing_fee,
	restaurant_reward_sum = EXCLUDED.restaurant_reward_sum
;