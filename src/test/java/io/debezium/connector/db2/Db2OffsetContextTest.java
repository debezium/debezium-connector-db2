/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.db2;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.AbstractSourceInfo;
import io.debezium.doc.FixFor;
import io.debezium.pipeline.source.snapshot.incremental.AbstractIncrementalSnapshotContext;
import io.debezium.pipeline.source.snapshot.incremental.IncrementalSnapshotContext;
import io.debezium.relational.TableId;

/**
 * Unit tests for {@link Db2OffsetContext}.
 */
public class Db2OffsetContextTest {

    private static final Lsn COMMIT_LSN = Lsn.valueOf("00000000:0000331a:00000000000910f4");
    private static final Lsn CHANGE_LSN = Lsn.valueOf("00000000:0000331a:00000000000910f0");

    private Db2ConnectorConfig connectorConfig;

    @BeforeEach
    public void beforeEach() {
        connectorConfig = new Db2ConnectorConfig(Configuration.create()
                .with(CommonConnectorConfig.TOPIC_PREFIX, "server1")
                .with(Db2ConnectorConfig.DATABASE_NAME, "testdb")
                .build());
    }

    @Test
    @FixFor("debezium/dbz#3392")
    public void shouldKeepIncrementalSnapshotStateInOffsetOfIncrementalSnapshotEvents() {
        final Db2OffsetContext offsetContext = new Db2OffsetContext(
                connectorConfig,
                TxLogPosition.valueOf(COMMIT_LSN, CHANGE_LSN),
                null,
                true);

        @SuppressWarnings("unchecked")
        final IncrementalSnapshotContext<TableId> incrementalSnapshotContext = (IncrementalSnapshotContext<TableId>) offsetContext
                .getIncrementalSnapshotContext();
        incrementalSnapshotContext.addDataCollectionNamesToSnapshot("correlation-1", List.of("testdb.db2inst1.a"), List.of(), "");

        // The offset of the events of an incremental snapshot window, emitted while the snapshot type is INCREMENTAL
        offsetContext.incrementalSnapshotEvents();
        final Map<String, Object> offset = new HashMap<>(offsetContext.getOffset());
        offsetContext.postSnapshotCompletion();

        assertThat(offset).containsKey(AbstractIncrementalSnapshotContext.INCREMENTAL_SNAPSHOT_KEY + "_collections");
        assertThat(offset).containsEntry(AbstractSourceInfo.SNAPSHOT_KEY, "INCREMENTAL");
        assertThat(offset).containsEntry(SourceInfo.COMMIT_LSN_KEY, COMMIT_LSN.toString());
        assertThat(offset).containsEntry(SourceInfo.CHANGE_LSN_KEY, CHANGE_LSN.toString());
        assertThat(offset).containsEntry("event_serial_no", 1L);

        // A restart from that offset must resume the incremental snapshot at the same stream position
        final Db2OffsetContext loaded = new Db2OffsetContext.Loader(connectorConfig).load(offset);
        assertThat(loaded.getIncrementalSnapshotContext().snapshotRunning()).isTrue();
        assertThat(loaded.getChangePosition()).isEqualTo(TxLogPosition.valueOf(COMMIT_LSN, CHANGE_LSN));
        assertThat(loaded.getEventSerialNo()).isEqualTo(1L);
        assertThat(loaded.getSnapshot()).isEmpty();
    }
}
