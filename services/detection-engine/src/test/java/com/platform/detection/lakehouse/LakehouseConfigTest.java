package com.platform.detection.lakehouse;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LakehouseConfigTest {

    private static final String ACCESS_KEY = "test-access-key";
    private static final String SECRET_KEY = "test-secret-key";

    @Test
    void defaultsMatchTheLocalComposeEndpoints() {
        LakehouseConfig config = LakehouseConfig.fromEnvironment(baseEnvironment());

        assertThat(config.catalogName()).isEqualTo("lakehouse");
        assertThat(config.catalogUri()).isEqualTo("http://127.0.0.1:8181");
        assertThat(config.warehouse()).isEqualTo("s3://lakehouse/warehouse");
        assertThat(config.namespace()).isEqualTo("lakehouse");
        assertThat(config.table()).isEqualTo("events_summary");
        assertThat(config.s3Endpoint()).isEqualTo("http://127.0.0.1:9000");
        assertThat(config.s3Region()).isEqualTo("us-east-1");
        assertThat(config.s3PathStyleAccess()).isTrue();
        assertThat(config.writeParallelism()).isEqualTo(1);
    }

    @Test
    void catalogPropertiesContainTheS3IoConfiguration() {
        LakehouseConfig config = LakehouseConfig.fromEnvironment(baseEnvironment());

        assertThat(config.catalogProperties())
                .containsEntry(CatalogProperties.URI, "http://127.0.0.1:8181")
                .containsEntry(CatalogProperties.WAREHOUSE_LOCATION,
                        "s3://lakehouse/warehouse")
                .containsEntry(CatalogProperties.FILE_IO_IMPL,
                        "org.apache.iceberg.aws.s3.S3FileIO")
                .containsEntry(S3FileIOProperties.ENDPOINT, "http://127.0.0.1:9000")
                .containsEntry(S3FileIOProperties.PATH_STYLE_ACCESS, "true")
                .containsEntry(S3FileIOProperties.ACCESS_KEY_ID, ACCESS_KEY)
                .containsEntry(S3FileIOProperties.SECRET_ACCESS_KEY, SECRET_KEY)
                .containsEntry(AwsClientProperties.CLIENT_REGION, "us-east-1");
    }

    @Test
    void missingCredentialsFailBeforeAnyLocalFallback() {
        Map<String, String> environment = baseEnvironment();
        environment.remove("DETECTION_LAKEHOUSE_S3_ACCESS_KEY");
        environment.remove("DETECTION_LAKEHOUSE_S3_SECRET_KEY");

        assertThatThrownBy(() -> LakehouseConfig.fromEnvironment(environment))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("DETECTION_LAKEHOUSE_S3_ACCESS_KEY")
                .hasMessageContaining("DETECTION_LAKEHOUSE_S3_SECRET_KEY");
    }

    @Test
    void rejectsNonS3WarehouseAndInvalidParallelism() {
        Map<String, String> environment = baseEnvironment();
        environment.put("DETECTION_LAKEHOUSE_WAREHOUSE", "file:///tmp/warehouse");
        environment.put("DETECTION_LAKEHOUSE_WRITE_PARALLELISM", "0");

        assertThatThrownBy(() -> LakehouseConfig.fromEnvironment(environment))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("warehouse must be an s3://bucket/path URI")
                .hasMessageContaining("writeParallelism");
    }

    @Test
    void toStringRedactsCredentials() {
        LakehouseConfig config = LakehouseConfig.fromEnvironment(baseEnvironment());

        assertThat(config.toString())
                .doesNotContain(ACCESS_KEY)
                .doesNotContain(SECRET_KEY)
                .contains("s3AccessKey=[redacted]")
                .contains("s3SecretKey=[redacted]");
    }

    private static Map<String, String> baseEnvironment() {
        Map<String, String> environment = new HashMap<>();
        environment.put("DETECTION_LAKEHOUSE_S3_ACCESS_KEY", ACCESS_KEY);
        environment.put("DETECTION_LAKEHOUSE_S3_SECRET_KEY", SECRET_KEY);
        return environment;
    }
}
