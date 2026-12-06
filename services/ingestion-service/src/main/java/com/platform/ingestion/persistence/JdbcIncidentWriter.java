package com.platform.ingestion.persistence;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

/**
 * Owns the transaction for incident writes.
 *
 * <p>Epoch registration is a strict forward move. A protected transition uses
 * one conditional statement requiring both the fencing epoch and the expected
 * version, then inserts an audit row in the same InnoDB transaction. A
 * zero-row update is classified and always rolled back; it is never success.</p>
 *
 * <p>SQL failures are translated to {@link IncidentPersistenceException}. The
 * expected domain outcomes remain separate types so the Resilience4j circuit
 * breaker can ignore them.</p>
 */
public final class JdbcIncidentWriter implements IncidentWriter {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcIncidentWriter.class);

    private final DataSource dataSource;
    private final JdbcIncidentRepository repository;

    public JdbcIncidentWriter(DataSource dataSource) {
        this(dataSource, new JdbcIncidentRepository(dataSource));
    }

    public JdbcIncidentWriter(DataSource dataSource, JdbcIncidentRepository repository) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
    }

    @Override
    public Incident create(String incidentId, String serviceName, String status, String title) {
        try {
            Incident incident = repository.create(incidentId, serviceName, status, title);
            LOG.info("incident created incidentId={} service={} epoch={} version={}",
                    incident.incidentId(), incident.serviceName(),
                    incident.epoch(), incident.version());
            return incident;
        } catch (SQLException ex) {
            throw persistenceFailure("create", ex);
        }
    }

    @Override
    public Incident createIfAbsent(
            String incidentId, String serviceName, String status, String title) {
        try {
            return repository.createIfAbsent(incidentId, serviceName, status, title);
        } catch (SQLException ex) {
            throw persistenceFailure("create", ex);
        }
    }

    @Override
    public EpochRegistrationResult registerEpoch(String incidentId, long newEpoch) {
        JdbcIncidentRepository.requireText(incidentId, "incidentId", 128);
        if (newEpoch < 0) {
            throw new IllegalArgumentException("newEpoch must be >= 0");
        }
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                int affected = repository.registerEpoch(connection, incidentId, newEpoch);
                if (affected == 1) {
                    connection.commit();
                    LOG.info("incident epoch registered incidentId={} epoch={}",
                            incidentId, newEpoch);
                    return EpochRegistrationResult.REGISTERED;
                }
                if (affected > 1) {
                    throw new SQLException(
                            "Epoch registration affected " + affected + " rows");
                }

                Incident current = repository.findById(connection, incidentId).orElse(null);
                if (current == null) {
                    throw new IncidentNotFoundException(incidentId);
                }
                if (current.epoch() == newEpoch) {
                    connection.rollback();
                    LOG.info("incident epoch already registered incidentId={} epoch={}",
                            incidentId, newEpoch);
                    return EpochRegistrationResult.IDEMPOTENT;
                }
                if (current.epoch() > newEpoch) {
                    throw new StaleEpochException(incidentId, newEpoch, current.epoch());
                }
                throw new SQLException("Epoch registration affected zero rows but stored epoch "
                        + current.epoch() + " is lower than requested " + newEpoch);
            } catch (SQLException ex) {
                rollback(connection, ex);
                throw persistenceFailure("registerEpoch", ex);
            } catch (RuntimeException ex) {
                rollback(connection, ex);
                throw ex;
            }
        } catch (SQLException ex) {
            throw persistenceFailure("registerEpoch", ex);
        }
    }

    @Override
    public Incident updateProtected(
            String incidentId,
            long fencingEpoch,
            long expectedVersion,
            String newStatus,
            String newTitle) {
        JdbcIncidentRepository.requireText(incidentId, "incidentId", 128);
        JdbcIncidentRepository.requireText(newStatus, "newStatus", 32);
        JdbcIncidentRepository.requireText(newTitle, "newTitle", 255);
        if (fencingEpoch < 0) {
            throw new IllegalArgumentException("fencingEpoch must be >= 0");
        }
        if (expectedVersion < 0) {
            throw new IllegalArgumentException("expectedVersion must be >= 0");
        }

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                int affected = repository.updateProtected(
                        connection, incidentId, fencingEpoch, expectedVersion,
                        newStatus, newTitle);
                if (affected == 0) {
                    Incident current = repository.findById(connection, incidentId).orElse(null);
                    if (current == null) {
                        throw new IncidentNotFoundException(incidentId);
                    }
                    if (current.epoch() != fencingEpoch) {
                        throw new StaleEpochException(
                                incidentId, fencingEpoch, current.epoch());
                    }
                    throw new OptimisticConcurrencyException(
                            incidentId, expectedVersion, current.version());
                }
                if (affected > 1) {
                    throw new SQLException(
                            "Protected update affected " + affected + " rows");
                }

                repository.insertAudit(
                        connection,
                        incidentId,
                        fencingEpoch,
                        expectedVersion,
                        expectedVersion + 1,
                        newStatus,
                        newTitle);
                Incident updated = repository.findById(connection, incidentId)
                        .orElseThrow(() -> new SQLException(
                                "Protected update did not produce a readable row"));
                connection.commit();
                LOG.info("incident updated incidentId={} epoch={} fromVersion={} toVersion={} "
                                + "status={}",
                        incidentId, fencingEpoch, expectedVersion,
                        updated.version(), updated.status());
                return updated;
            } catch (SQLException ex) {
                rollback(connection, ex);
                throw persistenceFailure("updateProtected", ex);
            } catch (RuntimeException ex) {
                rollback(connection, ex);
                throw ex;
            }
        } catch (SQLException ex) {
            throw persistenceFailure("updateProtected", ex);
        }
    }

    private static IncidentPersistenceException persistenceFailure(
            String operation, SQLException cause) {
        LOG.warn("incident persistence failure operation={} sqlState={} errorCode={} error={}",
                operation, cause.getSQLState(), cause.getErrorCode(),
                cause.getClass().getSimpleName());
        return new IncidentPersistenceException(operation, cause);
    }

    private static void rollback(Connection connection, Throwable primary) {
        try {
            connection.rollback();
        } catch (SQLException rollbackFailure) {
            primary.addSuppressed(rollbackFailure);
        }
    }
}
