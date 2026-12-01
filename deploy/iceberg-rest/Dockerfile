# The official 1.10.1 REST fixture already bundles Iceberg, the AWS SDK and
# S3FileIO. The only change is a writable, volume-backed directory for the
# SQLite catalog pointer so table registrations survive a container restart.
FROM apache/iceberg-rest-fixture:1.10.1

USER root
RUN mkdir -p /home/iceberg/catalog \
    && chown -R iceberg:iceberg /home/iceberg/catalog
USER iceberg
