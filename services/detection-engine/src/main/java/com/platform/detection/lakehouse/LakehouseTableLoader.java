package com.platform.detection.lakehouse;

import org.apache.iceberg.Table;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.rest.RESTCatalog;

import java.io.IOException;
import java.util.Objects;

/**
 * Serializable table loader for the REST catalog.
 *
 * <p>This intentionally avoids Iceberg's Hadoop-based {@code CatalogLoader}
 * path: the job jar does not bundle Hadoop and the local catalog is REST. The
 * transient catalog is reopened on the TaskManager after deserialization.</p>
 */
public final class LakehouseTableLoader implements TableLoader {

    private static final long serialVersionUID = 1L;

    private final LakehouseConfig config;
    private transient RESTCatalog catalog;

    public LakehouseTableLoader(LakehouseConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");
    }

    @Override
    public void open() {
        if (catalog == null) {
            catalog = LakehouseTable.openCatalog(config);
        }
    }

    @Override
    public boolean isOpen() {
        return catalog != null;
    }

    @Override
    public Table loadTable() {
        if (!isOpen()) {
            open();
        }
        return catalog.loadTable(config.tableIdentifier());
    }

    @Override
    public TableLoader clone() {
        return new LakehouseTableLoader(config);
    }

    @Override
    public void close() throws IOException {
        if (catalog != null) {
            catalog.close();
            catalog = null;
        }
    }

    @Override
    public String toString() {
        return "LakehouseTableLoader[catalog=" + config.catalogName()
                + ", table=" + config.namespace() + "." + config.table() + "]";
    }
}
