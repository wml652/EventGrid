FROM postgres:16

COPY postgresql.coordinator.conf postgresql.shard.conf postgresql.replica.conf postgresql.baseline.conf /etc/eventgrid/
COPY init/00-replication-hba.sh /docker-entrypoint-initdb.d/00-replication-hba.sh
COPY replica-entrypoint.sh /usr/local/bin/replica-entrypoint.sh

RUN chmod 0755 /usr/local/bin/replica-entrypoint.sh /docker-entrypoint-initdb.d/00-replication-hba.sh \
 && chown -R postgres:postgres /etc/eventgrid
