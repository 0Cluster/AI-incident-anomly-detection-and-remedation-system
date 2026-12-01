package com.platform.detection.lakehouse;

import com.platform.detection.model.IncidentAlert;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.apache.iceberg.flink.util.FlinkCompatibilityUtil;

import java.util.Objects;

/**
 * Appends alert rows to the Iceberg table. There is no equality-field or
 * upsert configuration: every successfully committed checkpoint adds a new
 * snapshot with new data files.
 */
public final class LakehouseSink {

    private LakehouseSink() {
    }

    public static DataStreamSink<RowData> append(
            DataStream<IncidentAlert> alerts,
            LakehouseConfig config,
            Table table) {
        Objects.requireNonNull(alerts, "alerts must not be null");
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(table, "table must not be null");

        RowType rowType = FlinkSchemaUtil.convert(table.schema());
        DataStream<RowData> rows = alerts
                .map(new IncidentAlertRowDataMapper())
                .returns(FlinkCompatibilityUtil.toTypeInfo(rowType))
                .name("alerts -> iceberg row data")
                .uid("alerts-to-iceberg-row-data");

        TableLoader tableLoader = new LakehouseTableLoader(config);
        return IcebergSink.forRowData(rows)
                .tableLoader(tableLoader)
                .writeParallelism(config.writeParallelism())
                .distributionMode(DistributionMode.NONE)
                .uidSuffix("lakehouse-events-summary")
                .append();
    }
}
