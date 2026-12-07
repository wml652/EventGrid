\set ON_ERROR_STOP on
\if :{?intl_host}
\else
\echo 'usage: psql -h <coordinator> -d eventgrid -v intl_host=IP -v intl_port=5432 -v apac_host=IP -v apac_port=5432 -v db_password=eventgrid -f scripts/configure_coordinator_lan.sql'
\quit
\endif

ALTER SERVER shard_intl OPTIONS (SET host :'intl_host', SET port :'intl_port');
ALTER SERVER shard_apac_mena OPTIONS (SET host :'apac_host', SET port :'apac_port');

ALTER USER MAPPING FOR postgres SERVER shard_intl OPTIONS (SET password :'db_password');
ALTER USER MAPPING FOR postgres SERVER shard_apac_mena OPTIONS (SET password :'db_password');

ALTER SYSTEM SET listen_addresses = '*';
ALTER SYSTEM SET max_prepared_transactions = 64;
ALTER SYSTEM SET enable_partitionwise_join = on;
ALTER SYSTEM SET enable_partitionwise_aggregate = on;
SELECT pg_reload_conf();

SELECT srvname, array_to_string(srvoptions, ', ') AS options FROM pg_foreign_server ORDER BY srvname;

SELECT count(*) AS intl_rows FROM events_intl;
SELECT count(*) AS apac_mena_rows FROM events_apac_mena;
