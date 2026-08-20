ALTER TABLE cdm.dm_settlement_report 
	ALTER COLUMN orders_count SET DEFAULT 0,
	ALTER COLUMN orders_total_sum SET DEFAULT 0,
	ALTER COLUMN orders_bonus_payment_sum SET DEFAULT 0,
	ALTER COLUMN orders_bonus_granted_sum SET DEFAULT 0,
	ALTER COLUMN order_processing_fee SET DEFAULT 0,
	ALTER COLUMN restaurant_reward_sum SET DEFAULT 0;

ALTER TABLE cdm.dm_settlement_report 
	ADD CHECK (orders_count >= 0),
	ADD CHECK (orders_total_sum >= 0),
	ADD CHECK (orders_bonus_payment_sum >= 0),
	ADD CHECK (orders_bonus_granted_sum >= 0),
	ADD CHECK (order_processing_fee >= 0),
	ADD CHECK (restaurant_reward_sum >= 0);