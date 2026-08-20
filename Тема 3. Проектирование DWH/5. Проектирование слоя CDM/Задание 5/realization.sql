ALTER TABLE cdm.dm_settlement_report 
ADD UNIQUE (restaurant_id, settlement_date);