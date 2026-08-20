SELECT DISTINCT 
	json_array_elements(o.event_value::JSON->'product_payments')->>'product_name' AS product_name
FROM public.outbox o 
WHERE o.event_value::JSON->'product_payments' IS NOT NULL;