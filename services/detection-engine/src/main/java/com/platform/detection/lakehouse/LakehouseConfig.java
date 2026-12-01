package com.platform.detection.lakehouse;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;

import java.io.Serializable;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Configuration for the append-only Iceberg sink.
 *
 * <p>This is deliberately separate from {@link com.platform.detection.config.DetectionConfig}
 * because it contains object-store credentials. The record stores them so the
 * Flink job graph can serialize the table loader, but its {@link #toString()}
 * redacts both values and the Iceberg property map is never logged.</p>
 */
public record LakehouseConfig(
        String catalogName,
        String catalogUri,
        String warehouse,
        String namespace,
        String table,
        String s3Endpoint,
        String s3AccessKey,
        String s3SecretKey,
        String s3Region,
        boolean s3PathStyleAccess,
        int writeParallelism) implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String DEFAULT_CATALOG_NAME = "lakehouse";
    public static final String DEFAULT_CATALOG_URI = "http://127.0.0.1:8181";
    public static final String DEFAULT_WAREHOUSE = "s3://lakehouse/warehouse";
    public static final String DEFAULT_NAMESPACE = "lakehouse";
    public static final String DEFAULT_TABLE = "events_summary";
    public static final String DEFAULT_S3_ENDPOINT = "http://127.0.0.1:9000";
    public static final String DEFAULT_S3_REGION = "us-east-1";
    public static final boolean DEFAULT_S3_PATH_STYLE_ACCESS = true;
    public static final int DEFAULT_WRITE_PARALLELISM = 1;

    private static final Pattern NAME_PATTERN = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final int MAX_NAME_LENGTH = 255;

    public LakehouseConfig {
        StringBuilder errors = new StringBuilder();
        requireName(catalogName, "catalogName", errors);
        requireHttpUri(catalogUri, "catalogUri", errors);
        requireS3Uri(warehouse, "warehouse", errors);
        requireName(namespace, "namespace", errors);
        requireName(table, "table", errors);
        requireHttpUri(s3Endpoint, "s3Endpoint", errors);
        requireText(s3AccessKey, "DETECTION_LAKEHOUSE_S3_ACCESS_KEY", errors);
        requireText(s3SecretKey, "DETECTION_LAKEHOUSE_S3_SECRET_KEY", errors);
        requireText(s3Region, "s3Region", errors);
        if (writeParallelism < 1 || writeParallelism > 8) {
            errors.append("writeParallelism must be between 1 and 8; ");
        }
        if (!errors.isEmpty()) {
            throw new IllegalArgumentException("Invalid lakehouse configuration: " + errors);
        }
    }

    public static LakehouseConfig fromEnvironment() {
        return fromEnvironment(System.getenv());
    }

    public static LakehouseConfig fromEnvironment(Map<String, String> environment) {
        Objects.requireNonNull(environment, "environment must not be null");
        return new LakehouseConfig(
                stringValue(environment, "DETECTION_LAKEHOUSE_CATALOG_NAME",
                        DEFAULT_CATALOG_NAME),
                stringValue(environment, "DETECTION_LAKEHOUSE_CATALOG_URI",
                        DEFAULT_CATALOG_URI),
                stringValue(environment, "DETECTION_LAKEHOUSE_WAREHOUSE",
                        DEFAULT_WAREHOUSE),
                stringValue(environment, "DETECTION_LAKEHOUSE_NAMESPACE",
                        DEFAULT_NAMESPACE),
                stringValue(environment, "DETECTION_LAKEHOUSE_TABLE",
                        DEFAULT_TABLE),
                stringValue(environment, "DETECTION_LAKEHOUSE_S3_ENDPOINT",
                        DEFAULT_S3_ENDPOINT),
                requiredValue(environment, "DETECTION_LAKEHOUSE_S3_ACCESS_KEY"),
                requiredValue(environment, "DETECTION_LAKEHOUSE_S3_SECRET_KEY"),
                stringValue(environment, "DETECTION_LAKEHOUSE_S3_REGION",
                        DEFAULT_S3_REGION),
                booleanValue(environment, "DETECTION_LAKEHOUSE_S3_PATH_STYLE_ACCESS",
                        DEFAULT_S3_PATH_STYLE_ACCESS),
                intValue(environment, "DETECTION_LAKEHOUSE_WRITE_PARALLELISM",
                        DEFAULT_WRITE_PARALLELISM));
    }

    public Namespace namespaceIdentifier() {
        return Namespace.of(namespace);
    }

    public TableIdentifier tableIdentifier() {
        return TableIdentifier.of(namespace, table);
    }

    /**
     * Catalog properties shared by the table-creation client and the Flink
     * table loader. This map contains credentials and must not be logged.
     */
    public Map<String, String> catalogProperties() {
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put(CatalogProperties.URI, catalogUri);
        properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse);
        properties.put(CatalogProperties.FILE_IO_IMPL, S3FileIO.class.getName());
        properties.put(S3FileIOProperties.ENDPOINT, s3Endpoint);
        properties.put(S3FileIOProperties.PATH_STYLE_ACCESS,
                Boolean.toString(s3PathStyleAccess));
        properties.put(S3FileIOProperties.ACCESS_KEY_ID, s3AccessKey);
        properties.put(S3FileIOProperties.SECRET_ACCESS_KEY, s3SecretKey);
        properties.put(AwsClientProperties.CLIENT_REGION, s3Region);
        return properties;
    }

    @Override
    public String toString() {
        return "LakehouseConfig["
                + "catalogName=" + catalogName
                + ", catalogUri=" + catalogUri
                + ", warehouse=" + warehouse
                + ", namespace=" + namespace
                + ", table=" + table
                + ", s3Endpoint=" + s3Endpoint
                + ", s3Region=" + s3Region
                + ", s3PathStyleAccess=" + s3PathStyleAccess
                + ", writeParallelism=" + writeParallelism
                + ", s3AccessKey=[redacted]"
                + ", s3SecretKey=[redacted]"
                + "]";
    }

    private static void requireName(String value, String name, StringBuilder errors) {
        if (value == null
                || value.isBlank()
                || value.length() > MAX_NAME_LENGTH
                || !NAME_PATTERN.matcher(value).matches()) {
            errors.append(name).append(" must match ").append(NAME_PATTERN.pattern())
                    .append(" and be at most ").append(MAX_NAME_LENGTH)
                    .append(" characters; ");
        }
    }

    private static void requireText(String value, String name, StringBuilder errors) {
        if (value == null || value.isBlank()) {
            errors.append(name).append(" must be set; ");
        }
    }

    private static void requireHttpUri(String value, String name, StringBuilder errors) {
        if (value == null || value.isBlank()) {
            errors.append(name).append(" must be set; ");
            return;
        }
        try {
            URI uri = URI.create(value);
            if (uri.getHost() == null
                    || (!"http".equalsIgnoreCase(uri.getScheme())
                    && !"https".equalsIgnoreCase(uri.getScheme()))) {
                errors.append(name).append(" must be an absolute http(s) URI; ");
            }
        } catch (IllegalArgumentException ex) {
            errors.append(name).append(" must be an absolute http(s) URI; ");
        }
    }

    private static void requireS3Uri(String value, String name, StringBuilder errors) {
        if (value == null || value.isBlank()) {
            errors.append(name).append(" must be set; ");
            return;
        }
        try {
            URI uri = URI.create(value);
            if (!"s3".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null) {
                errors.append(name).append(" must be an s3://bucket/path URI; ");
            }
        } catch (IllegalArgumentException ex) {
            errors.append(name).append(" must be an s3://bucket/path URI; ");
        }
    }

    private static String stringValue(
            Map<String, String> environment, String name, String defaultValue) {
        String raw = environment.get(name);
        return raw == null || raw.isBlank() ? defaultValue : raw.trim();
    }

    private static String requiredValue(Map<String, String> environment, String name) {
        String raw = environment.get(name);
        return raw == null || raw.isBlank() ? null : raw.trim();
    }

    private static int intValue(
            Map<String, String> environment, String name, int defaultValue) {
        String raw = environment.get(name);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(name + " must be an integer", ex);
        }
    }

    private static boolean booleanValue(
            Map<String, String> environment, String name, boolean defaultValue) {
        String raw = environment.get(name);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        String normalized = raw.trim();
        if ("true".equalsIgnoreCase(normalized)) {
            return true;
        }
        if ("false".equalsIgnoreCase(normalized)) {
            return false;
        }
        throw new IllegalArgumentException(name + " must be true or false");
    }
}
