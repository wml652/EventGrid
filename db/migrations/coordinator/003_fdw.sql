CREATE SERVER IF NOT EXISTS shard_intl
    FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (host '{{shard_intl_host}}', port '{{shard_intl_port}}', dbname '{{database}}',
             use_remote_estimate 'true', fetch_size '1000', async_capable 'true');

CREATE SERVER IF NOT EXISTS shard_apac_mena
    FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (host '{{shard_apac_mena_host}}', port '{{shard_apac_mena_port}}', dbname '{{database}}',
             use_remote_estimate 'true', fetch_size '1000', async_capable 'true');

CREATE USER MAPPING IF NOT EXISTS FOR {{user}} SERVER shard_intl
    OPTIONS (user '{{user}}', password '{{password}}');

CREATE USER MAPPING IF NOT EXISTS FOR {{user}} SERVER shard_apac_mena
    OPTIONS (user '{{user}}', password '{{password}}');
