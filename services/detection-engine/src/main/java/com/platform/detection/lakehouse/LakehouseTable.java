package com.platform.detection.lakehouse;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/**
 * The single Day 8 Iceberg table contract.
 *
 * <p>The table is append-oriented, format version 2 and partitioned by
 * {@code day(window_start)}. It has no equality fields and the Flink sink never
 * enables upsert semantics. Time columns are Iceberg {@code timestamptz} and
 * therefore store UTC instants; Trino renders them in the session time zone.</p>
 */
public final class LakehouseTable {

    private static final Logger LOG = LoggerFactory.getLogger(LakehouseTable.class);

    public static final String NAMESPACE = LakehouseConfig.DEFAULT_NAMESPACE;
    public static final String TABLE = LakehouseConfig.DEFAULT_TABLE;

    public static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "schema_version", Types.IntegerType.get()),
            Types.NestedField.required(2, "alert_id", Types.StringType.get()),
            Types.NestedField.required(3, "rule_id", Types.StringType.get()),
            Types.NestedField.required(4, "window_start", Types.TimestampType.withZone()),
            Types.NestedField.required(5, "window_end", Types.TimestampType.withZone()),
            Types.NestedField.required(6, "source", Types.StringType.get()),
            Types.NestedField.required(7, "event_type", Types.StringType.get()),
            Types.NestedField.required(8, "total_count", Types.LongType.get()),
            Types.NestedField.required(9, "error_count", Types.LongType.get()),
            Types.NestedField.required(10, "error_ratio", Types.DoubleType.get()),
            Types.NestedField.required(11, "errors_per_minute", Types.DoubleType.get()));

    /**
     * A day transform is deliberately low-cardinality for the expected
     * historical window queries and keeps each small smoke file from creating
     * a new partition. It is not a substitute for snapshot expiration.
     */
    public static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA)
            .day("window_start", "window_start_day")
            .build();

    public static final Map<String, String> TABLE_PROPERTIES = Map.of(
            TableProperties.FORMAT_VERSION, "2",
            // Avro keeps the slice runnable on the stock Flink image, which
            // deliberately has no Hadoop classes. The Parquet writer in
            // Iceberg 1.11.0 constructs org.apache.hadoop.conf.Configuration
            // even for S3FileIO output. The table remains a normal Iceberg
            // table and can be read by Trino; a later increment can add the
            // Hadoop/Parquet runtime if Parquet becomes a requirement.
            TableProperties.DEFAULT_FILE_FORMAT, "avro",
            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, "67108864",
            "commit.retry.num-retries", "4");

    private LakehouseTable() {
    }

    /**
     * Creates the namespace/table if needed and verifies that an existing
     * table still matches this contract. Creation is idempotent.
     */
    public static Table ensureTable(LakehouseConfig config) {
        Objects.requireNonNull(config, "config must not be null");
        try (RESTCatalog catalog = openCatalog(config)) {
            Namespace namespace = config.namespaceIdentifier();
            if (!catalog.namespaceExists(namespace)) {
                try {
                    catalog.createNamespace(namespace);
                    LOG.info("created Iceberg namespace {}", namespace);
                } catch (AlreadyExistsException ignored) {
                    // Another setup process won the race; the namespace exists.
                }
            }

            TableIdentifier identifier = config.tableIdentifier();
            Table table;
            if (catalog.tableExists(identifier)) {
                table = catalog.loadTable(identifier);
            } else {
                try {
                    table = catalog.createTable(identifier, SCHEMA, SPEC, TABLE_PROPERTIES);
                    LOG.info("created Iceberg table {} at {}", identifier, table.location());
                } catch (AlreadyExistsException ignored) {
                    table = catalog.loadTable(identifier);
                }
            }
            validateTable(table);
            return table;
        } catch (IOException ex) {
            throw new IllegalStateException(
                    "Could not close the Iceberg REST catalog after table setup", ex);
        } catch (RuntimeException ex) {
            throw new IllegalStateException(
                    "Could not create or validate Iceberg table "
                            + config.namespace() + "." + config.table()
                            + " through the REST catalog; no local fallback is used",
                    ex);
        }
    }

    public static Table loadTable(LakehouseConfig config) {
        Objects.requireNonNull(config, "config must not be null");
        try (RESTCatalog catalog = openCatalog(config)) {
            return catalog.loadTable(config.tableIdentifier());
        } catch (IOException ex) {
            throw new IllegalStateException("Could not close the Iceberg REST catalog", ex);
        }
    }

    static RESTCatalog openCatalog(LakehouseConfig config) {
        RESTCatalog catalog = new RESTCatalog();
        catalog.initialize(config.catalogName(), config.catalogProperties());
        return catalog;
    }

    private static void validateTable(Table table) {
        if (table.schema().columns().size() != SCHEMA.columns().size()) {
            throw new IllegalStateException(
                    "Iceberg table " + table.name() + " has "
                            + table.schema().columns().size()
                            + " columns, expected exactly " + SCHEMA.columns().size());
        }
        for (int index = 0; index < SCHEMA.columns().size(); index++) {
            Types.NestedField expected = SCHEMA.columns().get(index);
            Types.NestedField actual = table.schema().columns().get(index);
            if (!expected.name().equals(actual.name())) {
                throw new IllegalStateException(
                        "Iceberg table " + table.name() + " column " + index
                                + " is " + actual.name() + ", expected " + expected.name()
                                + " (column order must match the alert contract)");
            }
            if (!actual.type().equals(expected.type())) {
                throw new IllegalStateException(
                        "Iceberg table " + table.name() + " column " + expected.name()
                                + " has type " + actual.type() + ", expected "
                                + expected.type());
            }
        }

        Types.NestedField windowStart = table.schema().findField("window_start");
        if (windowStart == null || table.spec().fields().size() != 1) {
            throw new IllegalStateException(
                    "Iceberg table " + table.name()
                            + " must use exactly day(window_start) partitioning");
        }
        org.apache.iceberg.PartitionField partition = table.spec().fields().get(0);
        if (partition.sourceId() != windowStart.fieldId()
                || !"day".equals(partition.transform().toString())) {
            throw new IllegalStateException(
                    "Iceberg table " + table.name()
                            + " must use exactly day(window_start) partitioning");
        }

        String fileFormat = table.properties().getOrDefault(
                TableProperties.DEFAULT_FILE_FORMAT, "parquet");
        if (!"avro".equalsIgnoreCase(fileFormat)) {
            throw new IllegalStateException(
                    "Iceberg table " + table.name()
                            + " must use Avro data files for this Hadoop-free runtime; "
                            + "set write.format.default=avro or create a new table");
        }
    }
}
