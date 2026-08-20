CREATE TABLE stg.bonussystem_users(
	id int4 NOT NULL CONSTRAINT bonussystem_users_pkey PRIMARY KEY,
	order_user_id text NOT NULL
);

CREATE TABLE stg.bonussystem_ranks(
	id int4 NOT NULL CONSTRAINT bonussystem_ranks_pkey PRIMARY KEY,
	"name" varchar(2048) NOT NULL,
	bonus_percent numeric(19, 5) NOT NULL,
	min_payment_threshold numeric(19, 5) NOT NULL
);

CREATE TABLE stg.bonussystem_events(
	id int4 NOT NULL CONSTRAINT bonussystem_events_pkey PRIMARY KEY,
	event_ts timestamp NOT NULL,
	event_type varchar NOT NULL,
	event_value text NOT NULL
);
CREATE INDEX idx_bonussystem_events__event_ts ON stg.bonussystem_events USING btree (event_ts);