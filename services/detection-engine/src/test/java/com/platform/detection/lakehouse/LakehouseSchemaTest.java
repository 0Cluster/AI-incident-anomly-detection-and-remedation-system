package com.platform.detection.lakehouse;

import com.platform.detection.model.IncidentAlert;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class LakehouseSchemaTest {

    @Test
    void tableContractIsAppendOnlyAndDayPartitioned() {
        assertThat(LakehouseTable.SCHEMA.columns()).hasSize(11);
        assertThat(LakehouseTable.SCHEMA.findField("schema_version").type())
                .isEqualTo(Types.IntegerType.get());
        assertThat(LakehouseTable.SCHEMA.findField("window_start").type())
                .isEqualTo(Types.TimestampType.withZone());
        assertThat(LakehouseTable.SCHEMA.findField("window_end").type())
                .isEqualTo(Types.TimestampType.withZone());
        assertThat(LakehouseTable.SCHEMA.findField("total_count").type())
                .isEqualTo(Types.LongType.get());
        assertThat(LakehouseTable.SCHEMA.findField("error_ratio").type())
                .isEqualTo(Types.DoubleType.get());

        assertThat(LakehouseTable.SPEC.fields()).hasSize(1);
        assertThat(LakehouseTable.SPEC.fields().get(0).sourceId())
                .isEqualTo(LakehouseTable.SCHEMA.findField("window_start").fieldId());
        assertThat(LakehouseTable.SPEC.fields().get(0).transform().toString())
                .isEqualTo("day");
        assertThat(LakehouseTable.TABLE_PROPERTIES)
                .containsEntry(TableProperties.FORMAT_VERSION, "2")
                .containsEntry(TableProperties.DEFAULT_FILE_FORMAT, "avro");
    }

    @Test
    void mapperPreservesTheAlertContractAndUtcInstants() {
        IncidentAlert alert = new IncidentAlert(
                "alert-1",
                "ERROR_RATIO",
                "2026-01-01T00:00:00Z",
                "2026-01-01T00:05:00Z",
                "checkout-api",
                "payment.failed",
                260L,
                260L,
                1.0,
                52.0);

        RowData row = new IncidentAlertRowDataMapper().map(alert);

        assertThat(row.getInt(0)).isEqualTo(1);
        assertThat(row.getString(1).toString()).isEqualTo("alert-1");
        assertThat(row.getString(2).toString()).isEqualTo("ERROR_RATIO");
        assertThat(row.getTimestamp(3, 6).toInstant())
                .isEqualTo(Instant.parse("2026-01-01T00:00:00Z"));
        assertThat(row.getTimestamp(4, 6).toInstant())
                .isEqualTo(Instant.parse("2026-01-01T00:05:00Z"));
        assertThat(row.getString(5).toString()).isEqualTo("checkout-api");
        assertThat(row.getString(6).toString()).isEqualTo("payment.failed");
        assertThat(row.getLong(7)).isEqualTo(260L);
        assertThat(row.getLong(8)).isEqualTo(260L);
        assertThat(row.getDouble(9)).isEqualTo(1.0);
        assertThat(row.getDouble(10)).isEqualTo(52.0);
    }
}
