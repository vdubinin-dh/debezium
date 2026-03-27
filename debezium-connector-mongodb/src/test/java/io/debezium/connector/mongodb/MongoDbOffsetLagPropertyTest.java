/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Method;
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
 * Property-based tests for the offset lag safety guarantee.
 *
 * <p>These tests verify the core safety invariant: after processing a change stream event,
 * the offset returned by {@link MongoDbOffsetContext#getOffset()} must NOT contain the
 * current event's resume token. If it does, the committed offset can advance past what
 * has been durably delivered to the Kafka broker, causing permanent data loss on
 * connector shutdown or crash.
 *
 * <p><b>TDD contract:</b> These tests are written against the existing
 * {@link MongoDbOffsetContext} public API and compile on both original (unpatched) and
 * patched code. On original code they <b>fail</b>, demonstrating the data loss bug.
 * On patched code they <b>pass</b>, demonstrating the fix.
 *
 * <p>The offset lag mechanism ({@code enableOffsetLag()}, {@code snapshotForLag()}) is
 * detected and invoked via reflection. On original code these methods do not exist, so
 * the lag is not active and {@code getOffset()} returns the current event's token —
 * exactly the behavior that causes data loss.
 */
public class MongoDbOffsetLagPropertyTest {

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

    /**
     * Simulates what {@code MongoDbStreamingChangeEventSource.readChangeStream()} does
     * before entering the streaming loop. On patched code this enables offset lag; on
     * original code it's a no-op.
     */
    private void simulateStreamingStart(MongoDbOffsetContext ctx) {
        invokeIfExists(ctx, "enableOffsetLag");
    }

    /**
     * Simulates what {@code MongoDbStreamingChangeEventSource.dispatchChangeEvent()} does
     * before updating the offset: captures the current offset as the lagged value. On
     * original code this is a no-op.
     */
    private void simulatePreEventSnapshot(MongoDbOffsetContext ctx) {
        invokeIfExists(ctx, "snapshotForLag");
    }

    private void invokeIfExists(Object target, String methodName) {
        try {
            Method method = target.getClass().getMethod(methodName);
            method.invoke(target);
        }
        catch (NoSuchMethodException e) {
            // Method does not exist on unpatched code — lag not available
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to invoke " + methodName, e);
        }
    }

    // ---- Core safety invariant tests ----

    @Test
    void dataChangeOffsetMustNotContainCurrentEventToken() {
        // Establish initial position
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        simulateStreamingStart(context);

        // Process event B — simulating dispatchChangeEvent() flow:
        // 1. snapshotForLag() captures previous offset (patched code)
        // 2. changeStreamEvent() updates position to B
        // 3. getOffset() is called to build the SourceRecord
        simulatePreEventSnapshot(context);
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_B, TIMESTAMP_B));
        Map<String, ?> sourceRecordOffset = context.getOffset();

        // SAFETY INVARIANT: the offset embedded in B's SourceRecord must NOT contain
        // B's own resume token. If it does, the committed offset can advance to B's
        // token even when B has not been durably delivered, causing data loss on
        // connector restart.
        //
        // On UNPATCHED code: getOffset() returns B's token → assertion FAILS
        // On PATCHED code: getOffset() returns A's token → assertion PASSES
        assertThat(sourceRecordOffset.get(SourceInfo.RESUME_TOKEN))
                .as("SourceRecord offset must not contain the current event's resume token. " +
                        "Returning token_B here means the committed offset can advance past " +
                        "actual delivery, causing data loss if B is not durably written before shutdown.")
                .isNotEqualTo(RESUME_TOKEN_B_BASE64);
    }

    @Test
    void dataChangeOffsetMustLagByOneEvent() {
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        simulateStreamingStart(context);

        // Process event B
        simulatePreEventSnapshot(context);
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_B, TIMESTAMP_B));
        Map<String, ?> offsetForB = context.getOffset();

        // Process event C
        simulatePreEventSnapshot(context);
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_C, TIMESTAMP_C));
        Map<String, ?> offsetForC = context.getOffset();

        // B's SourceRecord should carry A's token
        assertThat(offsetForB.get(SourceInfo.RESUME_TOKEN))
                .as("Event B's SourceRecord offset should carry A's resume token (one-event lag)")
                .isEqualTo(RESUME_TOKEN_A_BASE64);

        // C's SourceRecord should carry B's token
        assertThat(offsetForC.get(SourceInfo.RESUME_TOKEN))
                .as("Event C's SourceRecord offset should carry B's resume token (one-event lag)")
                .isEqualTo(RESUME_TOKEN_B_BASE64);
    }

    @Test
    void heartbeatOffsetMustNotContainCurrentResumeToken() {
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        simulateStreamingStart(context);

        // Process heartbeat B — simulating dispatchHeartbeatEvent() flow:
        // 1. snapshotForLag()
        // 2. noEvent() updates resume token
        // 3. getOffset() called for heartbeat SourceRecord
        simulatePreEventSnapshot(context);
        context.noEvent(createMockHeartbeat(RESUME_TOKEN_B));
        Map<String, ?> heartbeatOffset = context.getOffset();

        // Heartbeat SourceRecords must also be lagged. A heartbeat with an
        // un-lagged offset can advance the committed position past the last
        // durably delivered data record.
        assertThat(heartbeatOffset.get(SourceInfo.RESUME_TOKEN))
                .as("Heartbeat offset must not advance past the previous confirmed position. " +
                        "Un-lagged heartbeat offsets can cause the same data loss as un-lagged data offsets.")
                .isNotEqualTo(RESUME_TOKEN_B_BASE64);
    }

    @Test
    void firstEventOffsetMustNotContainItsOwnToken() {
        // Fresh context — no events yet
        simulateStreamingStart(context);

        // Very first streaming event
        simulatePreEventSnapshot(context);
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        Map<String, ?> firstOffset = context.getOffset();

        // Even the first event must not carry its own token. If the first event's
        // SourceRecord is produced but not durably delivered, and the committed offset
        // contains A's token, the connector will skip A on restart.
        assertThat(firstOffset.get(SourceInfo.RESUME_TOKEN))
                .as("First streaming event's SourceRecord must not carry its own resume token. " +
                        "On restart from the pre-streaming position, the event will be replayed as a duplicate.")
                .isNotEqualTo(RESUME_TOKEN_A_BASE64);
    }

    @Test
    void shutdownScenario_offsetMustPointBeforeUndeliveredEvent() {
        // Simulate a realistic shutdown scenario:
        // Events A, B, C are processed. C is produced to Kafka but NOT durably delivered.
        // On shutdown, Kafka Connect commits the offset from C's SourceRecord.
        // After restart, the connector should replay C (not skip it).

        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        simulateStreamingStart(context);

        // Process A (already done above), B, C
        simulatePreEventSnapshot(context);
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_B, TIMESTAMP_B));

        simulatePreEventSnapshot(context);
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_C, TIMESTAMP_C));
        Map<String, ?> offsetFromC = context.getOffset();

        // This is the offset that Kafka Connect would commit on shutdown.
        // It must NOT point to C (which wasn't durably delivered).
        // It should point to B at most, so that C is replayed on restart.
        assertThat(offsetFromC.get(SourceInfo.RESUME_TOKEN))
                .as("On shutdown, the committed offset must point before the undelivered event. " +
                        "If it points to C, the connector skips C on restart — permanent data loss.")
                .isNotEqualTo(RESUME_TOKEN_C_BASE64);

        // Specifically, it should be B's token
        assertThat(offsetFromC.get(SourceInfo.RESUME_TOKEN))
                .as("The committed offset should be the previous event's token (B), " +
                        "so the undelivered event (C) is replayed on restart.")
                .isEqualTo(RESUME_TOKEN_B_BASE64);
    }

    // ---- Batch-level safety tests ----

    @Test
    void batchLevelLag_allEventsInBatchCarrySameOffset() {
        // Simulate batch-level lag: markBatchBoundary + snapshotForLagAtBatchBoundary
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        simulateStreamingStart(context);

        // Signal batch boundary (as poll thread would after queue.poll())
        invokeIfExists(context, "markBatchBoundary");
        // Streaming thread checks boundary at loop top
        invokeIfExists(context, "snapshotForLagAtBatchBoundary");

        // Process events B, C in same batch — no boundary between them
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_B, TIMESTAMP_B));
        Map<String, ?> offsetForB = context.getOffset();

        invokeIfExists(context, "snapshotForLagAtBatchBoundary"); // no boundary → no-op
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_C, TIMESTAMP_C));
        Map<String, ?> offsetForC = context.getOffset();

        // Both B and C must carry A's token (all events in same batch)
        assertThat(offsetForB.get(SourceInfo.RESUME_TOKEN))
                .as("All events in a batch must carry the same offset (previous batch end)")
                .isEqualTo(RESUME_TOKEN_A_BASE64);
        assertThat(offsetForC.get(SourceInfo.RESUME_TOKEN))
                .as("All events in a batch must carry the same offset (previous batch end)")
                .isEqualTo(RESUME_TOKEN_A_BASE64);

        // Neither should contain their own token
        assertThat(offsetForB.get(SourceInfo.RESUME_TOKEN))
                .isNotEqualTo(RESUME_TOKEN_B_BASE64);
        assertThat(offsetForC.get(SourceInfo.RESUME_TOKEN))
                .isNotEqualTo(RESUME_TOKEN_C_BASE64);
    }

    @Test
    void batchLevelLag_shutdownProtectsEntireBatch() {
        // Simulate: batch [B, C, D] submitted but not ACKed. Shutdown occurs.
        // Committed offset should be from end of PREVIOUS batch, not current.
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_A, TIMESTAMP_A));
        simulateStreamingStart(context);

        // Batch boundary after initial events
        invokeIfExists(context, "markBatchBoundary");
        invokeIfExists(context, "snapshotForLagAtBatchBoundary");

        // Process batch [B, C]
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_B, TIMESTAMP_B));
        context.changeStreamEvent(createMockEvent(RESUME_TOKEN_C, TIMESTAMP_C));

        // The last record's offset is what would be committed on shutdown
        Map<String, ?> committedOffset = context.getOffset();

        // Must be A's token, not C's — so restart replays B, C
        assertThat(committedOffset.get(SourceInfo.RESUME_TOKEN))
                .as("On shutdown, committed offset must protect the entire batch. " +
                        "Committed offset should be A's token so B and C are replayed on restart.")
                .isEqualTo(RESUME_TOKEN_A_BASE64);
    }

    // ---- Helpers ----

    private ChangeStreamDocument<BsonDocument> createMockEvent(BsonDocument resumeToken, BsonTimestamp clusterTime) {
        return new ChangeStreamDocument<>(
                OperationType.INSERT.getValue(),
                resumeToken,
                BsonDocument.parse("{db: \"test\", coll: \"names\"}"),
                null, null, null,
                new BsonDocument("_id", new BsonObjectId(new ObjectId())),
                clusterTime,
                null, null, null, null, null, null);
    }

    private ResumableChangeStreamEvent<BsonDocument> createMockHeartbeat(BsonDocument resumeToken) {
        return new ResumableChangeStreamEvent<>(resumeToken);
    }
}
