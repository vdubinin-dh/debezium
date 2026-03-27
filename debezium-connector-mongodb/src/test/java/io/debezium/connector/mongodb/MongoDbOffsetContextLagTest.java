/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.bson.BsonDocument;
import org.bson.BsonObjectId;
import org.bson.BsonTimestamp;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.OperationType;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.mongodb.events.BufferingChangeStreamCursor.ResumableChangeStreamEvent;

/**
 * Tests for the offset lag mechanism in {@link MongoDbOffsetContext}.
 *
 * <p>The offset lag ensures that each SourceRecord carries the <em>previous</em> event's
 * resume token instead of the current event's, so the committed offset never advances
 * past what has been durably delivered to the broker. On restart this produces at most
 * one duplicate event — never a gap.
 */
public class MongoDbOffsetContextLagTest {

    private static final String RESUME_TOKEN_A_JSON = "{ \"_data\" : \"8263515EA0000000010000000000000001\" }";
    private static final String RESUME_TOKEN_B_JSON = "{ \"_data\" : \"8263515EA0000000020000000000000002\" }";
    private static final String RESUME_TOKEN_C_JSON = "{ \"_data\" : \"8263515EA0000000030000000000000003\" }";

    private static final BsonDocument RESUME_TOKEN_A = BsonDocument.parse(RESUME_TOKEN_A_JSON);
    private static final BsonDocument RESUME_TOKEN_B = BsonDocument.parse(RESUME_TOKEN_B_JSON);
    private static final BsonDocument RESUME_TOKEN_C = BsonDocument.parse(RESUME_TOKEN_C_JSON);

    private static final String RESUME_TOKEN_A_BASE64 = ResumeTokens.toBase64(RESUME_TOKEN_A);
    private static final String RESUME_TOKEN_B_BASE64 = ResumeTokens.toBase64(RESUME_TOKEN_B);
    private static final String RESUME_TOKEN_C_BASE64 = ResumeTokens.toBase64(RESUME_TOKEN_C);

    private static final BsonTimestamp TIMESTAMP_A = new BsonTimestamp(1000, 1);
    private static final BsonTimestamp TIMESTAMP_B = new BsonTimestamp(2000, 1);
    private static final BsonTimestamp TIMESTAMP_C = new BsonTimestamp(3000, 1);

    private MongoDbOffsetContext context;

    @BeforeEach
    void setUp() {
        var config = new MongoDbConnectorConfig(Configuration.create()
                .with(MongoDbConnectorConfig.CONNECTION_STRING, "mongodb://localhost:27017/?replicaSet=rs0")
                .with(CommonConnectorConfig.TOPIC_PREFIX, "test")
                .build());
        context = MongoDbOffsetContext.empty(config);
    }

    @Test
    void getOffsetReturnsCurrentWhenLagDisabled() {
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));

        Map<String, ?> offset = context.getOffset();
        assertThat(offset.get(SourceInfo.RESUME_TOKEN)).isEqualTo(RESUME_TOKEN_A_BASE64);
        assertThat(offset.get(SourceInfo.TIMESTAMP)).isEqualTo(TIMESTAMP_A.getTime());
    }

    @Test
    void enableOffsetLagCapturesInitialOffset() {
        // Simulate a loaded position from a previous run
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        Map<String, ?> initialOffset = context.getOffset();

        // Enable lag — captures current position as initial lagged offset
        context.enableOffsetLag();

        // Process a new event
        context.snapshotForLag();
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_B, TIMESTAMP_B));

        // getOffset() should return the initial position, not B's
        Map<String, ?> offset = context.getOffset();
        assertThat(offset.get(SourceInfo.RESUME_TOKEN)).isEqualTo(initialOffset.get(SourceInfo.RESUME_TOKEN));
        assertThat(offset.get(SourceInfo.TIMESTAMP)).isEqualTo(initialOffset.get(SourceInfo.TIMESTAMP));
    }

    @Test
    void snapshotForLagCreatesOneEventLag() {
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        context.enableOffsetLag();

        // Process event B — offset should be A's token
        context.snapshotForLag();
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_B, TIMESTAMP_B));
        Map<String, ?> offsetAfterB = context.getOffset();
        assertThat(offsetAfterB.get(SourceInfo.RESUME_TOKEN)).isEqualTo(RESUME_TOKEN_A_BASE64);
        assertThat(offsetAfterB.get(SourceInfo.TIMESTAMP)).isEqualTo(TIMESTAMP_A.getTime());

        // Process event C — offset should be B's token
        context.snapshotForLag();
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_C, TIMESTAMP_C));
        Map<String, ?> offsetAfterC = context.getOffset();
        assertThat(offsetAfterC.get(SourceInfo.RESUME_TOKEN)).isEqualTo(RESUME_TOKEN_B_BASE64);
        assertThat(offsetAfterC.get(SourceInfo.TIMESTAMP)).isEqualTo(TIMESTAMP_B.getTime());
    }

    @Test
    void firstEventCarriesPreStreamingOffset() {
        // Fresh context — no events yet, initial position
        Map<String, ?> preStreamingOffset = context.getOffset();
        context.enableOffsetLag();

        // First event
        context.snapshotForLag();
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));

        // Offset should be the pre-streaming initial offset
        Map<String, ?> offset = context.getOffset();
        assertThat(offset.get(SourceInfo.TIMESTAMP)).isEqualTo(preStreamingOffset.get(SourceInfo.TIMESTAMP));
        assertThat(offset.get(SourceInfo.ORDER)).isEqualTo(preStreamingOffset.get(SourceInfo.ORDER));
        // No resume token in initial offset
        assertThat(offset.get(SourceInfo.RESUME_TOKEN)).isNull();
    }

    @Test
    void heartbeatOffsetIsLagged() {
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        context.enableOffsetLag();

        // Simulate a heartbeat (no document, just resume token)
        context.snapshotForLag();
        context.noEvent(createMockHeartbeat(RESUME_TOKEN_B));

        // Offset should still be A's token
        Map<String, ?> offset = context.getOffset();
        assertThat(offset.get(SourceInfo.RESUME_TOKEN)).isEqualTo(RESUME_TOKEN_A_BASE64);
    }

    @Test
    void snapshotForLagIsNoOpWhenDisabled() {
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));

        // Call snapshotForLag without enabling lag — should not throw
        context.snapshotForLag();

        // getOffset should still return current (unlagged) offset
        Map<String, ?> offset = context.getOffset();
        assertThat(offset.get(SourceInfo.RESUME_TOKEN)).isEqualTo(RESUME_TOKEN_A_BASE64);
    }

    @Test
    void lagNotEnabledDuringInitialSnapshot() {
        context.startInitialSnapshot();
        // Even if enableOffsetLag is called, snapshot offsets should include INITIAL_SYNC
        // Note: in practice enableOffsetLag() is only called after snapshot completion,
        // but we test that buildCurrentOffset() correctly handles snapshot mode
        context.enableOffsetLag();

        Map<String, ?> offset = context.getOffset();
        // The lagged offset was captured during snapshot — it should have INITIAL_SYNC
        assertThat(offset.get(SourceInfo.INITIAL_SYNC)).isEqualTo(true);
    }

    @Test
    @SuppressWarnings("unchecked")
    void laggedOffsetIsIndependentMapInstance() {
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        context.enableOffsetLag();

        // Get the lagged offset
        Map<String, ?> offset1 = context.getOffset();

        // Process next event
        context.snapshotForLag();
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_B, TIMESTAMP_B));
        Map<String, ?> offset2 = context.getOffset();

        // Mutate offset1 — should not affect offset2
        ((Map<String, Object>) offset1).put("mutated", "yes");
        assertThat(offset2.containsKey("mutated")).isFalse();
    }

    // --- Helpers ---

    private ChangeStreamDocument<BsonDocument> createMockEvent(BsonDocument resumeToken, BsonTimestamp clusterTime) {
        return new ChangeStreamDocument<>(
                OperationType.INSERT.getValue(),
                resumeToken,
                BsonDocument.parse("{db: \"test\", coll: \"names\"}"),
                null, // destinationNamespaceDocument
                null, // fullDocument
                null, // fullDocumentBeforeChange
                new BsonDocument("_id", new BsonObjectId(new ObjectId())),
                clusterTime,
                null, // updateDescription
                null, // txnNumber
                null, // lsid
                null, // wallTime
                null, // splitEvent
                null  // extraElements
        );
    }

    private ResumableChangeStreamEvent<BsonDocument> createMockHeartbeat(BsonDocument resumeToken) {
        return new ResumableChangeStreamEvent<>(resumeToken);
    }
}
