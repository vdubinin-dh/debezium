/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mongodb;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.bson.BsonDocument;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.mongodb.MongoException;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocument;
import com.mongodb.client.model.changestream.FullDocumentBeforeChange;

import io.debezium.connector.mongodb.connection.MongoDbConnection;
import io.debezium.connector.mongodb.connection.MongoDbConnections;
import io.debezium.connector.mongodb.events.BufferingChangeStreamCursor;
import io.debezium.connector.mongodb.events.BufferingChangeStreamCursor.ResumableChangeStreamEvent;
import io.debezium.connector.mongodb.events.SplitEventHandler;
import io.debezium.connector.mongodb.metrics.MongoDbStreamingChangeEventSourceMetrics;
import io.debezium.connector.mongodb.recordemitter.MongoDbChangeRecordEmitter;
import io.debezium.function.BlockingRunnable;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.util.Clock;

/**
 * @author Chris Cranford
 */
public class MongoDbStreamingChangeEventSource implements StreamingChangeEventSource<MongoDbPartition, MongoDbOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(MongoDbStreamingChangeEventSource.class);

    private final MongoDbConnectorConfig connectorConfig;
    private final EventDispatcher<MongoDbPartition, CollectionId> dispatcher;
    private final ErrorHandler errorHandler;
    private final Clock clock;

    private final MongoDbTaskContext taskContext;
    private final MongoDbStreamingChangeEventSourceMetrics streamingMetrics;
    private final SnapshotterService snapshotterService;
    private MongoDbOffsetContext effectiveOffset;

    // Pipeline debug counters
    private final AtomicLong cursorReceivedCount = new AtomicLong(0);
    private final AtomicLong cursorNullCount = new AtomicLong(0);
    private final AtomicLong dispatchedCount = new AtomicLong(0);
    private final AtomicLong dispatchReturnedFalseCount = new AtomicLong(0);
    private final AtomicLong heartbeatCount = new AtomicLong(0);
    private final AtomicLong errorCount = new AtomicLong(0);
    private final AtomicLong splitFragmentCount = new AtomicLong(0);
    private final AtomicLong fullDocNullCount = new AtomicLong(0);
    private volatile long lastConsumerLogTime = System.currentTimeMillis();
    private static final long CONSUMER_LOG_INTERVAL_MS = 10_000;

    public MongoDbStreamingChangeEventSource(MongoDbConnectorConfig connectorConfig, MongoDbTaskContext taskContext,
                                             EventDispatcher<MongoDbPartition, CollectionId> dispatcher,
                                             ErrorHandler errorHandler, Clock clock, MongoDbStreamingChangeEventSourceMetrics streamingMetrics,
                                             SnapshotterService snapshotterService) {
        this.connectorConfig = connectorConfig;
        this.dispatcher = dispatcher;
        this.errorHandler = errorHandler;
        this.clock = clock;
        this.taskContext = taskContext;
        this.streamingMetrics = streamingMetrics;
        this.snapshotterService = snapshotterService;
    }

    @Override
    public void init(MongoDbOffsetContext offsetContext) {
        this.effectiveOffset = offsetContext == null ? emptyOffsets(connectorConfig) : offsetContext;
    }

    /**
     *
     * @param context contextual information for this source's execution
     * @param partition the source partition from which the changes should be streamed
     * @param offsetContext unused as effective offset is build by {@link #init(MongoDbOffsetContext)}
     */
    @Override
    public void execute(ChangeEventSourceContext context, MongoDbPartition partition, MongoDbOffsetContext offsetContext) {

        if (!snapshotterService.getSnapshotter().shouldStream()) {
            LOGGER.info("Streaming is not enabled in configuration");
            return;
        }

        try (MongoDbConnection mongo = MongoDbConnections.create(taskContext.getRawConfig(), dispatcher, partition)) {
            mongo.execute("Reading change stream", client -> {
                readChangeStream(client, context, partition);
            });
        }
        catch (Throwable t) {
            LOGGER.error("Streaming failed", t);
            errorHandler.setProducerThrowable(t);
        }
    }

    @Override
    public MongoDbOffsetContext getOffsetContext() {
        return effectiveOffset;
    }

    private void readChangeStream(MongoClient client, ChangeEventSourceContext context, MongoDbPartition partition) {
        LOGGER.info("Reading change stream");
        final SplitEventHandler<BsonDocument> splitHandler = new SplitEventHandler<>();
        final ChangeStreamIterable<BsonDocument> stream = initChangeStream(client, effectiveOffset);
        if (connectorConfig.isStreamingOffsetLagEnabled()) {
            effectiveOffset.enableOffsetLag();
        }

        try (var cursor = BufferingChangeStreamCursor.fromIterable(stream, taskContext, streamingMetrics, clock).start()) {
            while (context.isRunning()) {
                waitWhenStreamingPaused(context, cursor);
                effectiveOffset.snapshotForLagAtBatchBoundary();
                var resumableEvent = cursor.tryNext();
                if (resumableEvent == null) {
                    cursorNullCount.incrementAndGet();
                    logConsumerCountersIfNeeded();
                    continue;
                }

                if (resumableEvent.hasDocument()) {
                    cursorReceivedCount.incrementAndGet();
                }

                var result = resumableEvent.document
                        .map(doc -> processChangeStreamDocument(doc, splitHandler, partition, effectiveOffset))
                        .orElseGet(() -> errorHandled(() -> dispatchHeartbeatEvent(resumableEvent, partition, effectiveOffset)));

                if (result == StreamStatus.ERROR) {
                    errorCount.incrementAndGet();
                    LOGGER.info("PIPELINEDEBUG readChangeStream exiting on ERROR. Counters: cursorReceived={}, cursorNull={}, dispatched={}, heartbeat={}, errors={}",
                            cursorReceivedCount.get(), cursorNullCount.get(), dispatchedCount.get(), heartbeatCount.get(), errorCount.get());
                    return;
                }
                logConsumerCountersIfNeeded();
            }
            LOGGER.info(
                    "PIPELINEDEBUG readChangeStream loop ended (context not running). Counters: cursorReceived={}, cursorNull={}, dispatched={}, heartbeat={}, errors={}",
                    cursorReceivedCount.get(), cursorNullCount.get(), dispatchedCount.get(), heartbeatCount.get(), errorCount.get());
        }
        catch (MongoException e) {
            LOGGER.error("Error while reading change stream", e);
            errorHandler.setProducerThrowable(e);
        }
    }

    private void logConsumerCountersIfNeeded() {
        long now = System.currentTimeMillis();
        if (now - lastConsumerLogTime >= CONSUMER_LOG_INTERVAL_MS) {
            lastConsumerLogTime = now;
            LOGGER.info(
                    "PIPELINEDEBUG [consumer] cursorReceived={}, cursorNull={}, dispatched={}, dispatchFalse={}, heartbeat={}, errors={}, splitFragments={}, fullDocNull={}",
                    cursorReceivedCount.get(), cursorNullCount.get(), dispatchedCount.get(), dispatchReturnedFalseCount.get(),
                    heartbeatCount.get(), errorCount.get(), splitFragmentCount.get(), fullDocNullCount.get());
        }
    }

    private void waitWhenStreamingPaused(ChangeEventSourceContext context, BufferingChangeStreamCursor cursor) {
        if (context.isPaused()) {
            errorHandled(() -> {
                LOGGER.info("Streaming will now pause");
                cursor.pause();
                context.streamingPaused();
                context.waitSnapshotCompletion();
                cursor.resume();
                LOGGER.info("Streaming resumed");
            });
        }
    }

    private StreamStatus processChangeStreamDocument(
                                                     ChangeStreamDocument<BsonDocument> document,
                                                     SplitEventHandler<BsonDocument> splitHandler,
                                                     MongoDbPartition partition,
                                                     MongoDbOffsetContext offsetContext) {
        LOGGER.trace("Arrived Change Stream event: {}", document);

        if (document.getFullDocument() == null) {
            fullDocNullCount.incrementAndGet();
            LOGGER.warn("PIPELINEDEBUG [fullDocNull] op={}, key={}, token={}",
                    document.getOperationTypeString(),
                    document.getDocumentKey(),
                    document.getResumeToken());
        }

        var handled = splitHandler.handle(document);
        if (handled.isEmpty()) {
            splitFragmentCount.incrementAndGet();
            LOGGER.info("PIPELINEDEBUG [splitFragment] event is a non-final fragment, buffered. key={}, token={}",
                    document.getDocumentKey(), document.getResumeToken());
            return StreamStatus.NEXT;
        }

        return errorHandled(() -> dispatchChangeEvent(handled.get(), partition, offsetContext));
    }

    private void dispatchChangeEvent(
                                     ChangeStreamDocument<BsonDocument> event,
                                     MongoDbPartition partition,
                                     MongoDbOffsetContext offsetContext)
            throws InterruptedException {
        var collectionId = new CollectionId(
                event.getNamespace().getDatabaseName(),
                event.getNamespace().getCollectionName());

        var emitter = new MongoDbChangeRecordEmitter(partition, offsetContext, clock, event, connectorConfig);
        offsetContext.changeStreamEvent(event);
        boolean result = dispatcher.dispatchDataChangeEvent(partition, collectionId, emitter);
        dispatchedCount.incrementAndGet();

        if (!result) {
            dispatchReturnedFalseCount.incrementAndGet();
            LOGGER.warn("PIPELINEDEBUG [dispatchFailed] dispatchDataChangeEvent returned false! op={}, key={}, token={}",
                    event.getOperationTypeString(),
                    event.getDocumentKey(),
                    event.getResumeToken());
        }
    }

    private void dispatchHeartbeatEvent(
                                        ResumableChangeStreamEvent<BsonDocument> event,
                                        MongoDbPartition partition,
                                        MongoDbOffsetContext offsetContext)
            throws InterruptedException {
        LOGGER.trace("No Change Stream event arrived");
        offsetContext.noEvent(event);
        dispatcher.dispatchHeartbeatEvent(partition, offsetContext);
        heartbeatCount.incrementAndGet();
    }

    private StreamStatus errorHandled(BlockingRunnable action) {
        try {
            action.run();
            return StreamStatus.DISPATCHED;
        }
        catch (InterruptedException e) {
            LOGGER.warn("PIPELINEDEBUG [errorHandled] InterruptedException caught — returning ERROR, event may be lost", e);
            Thread.currentThread().interrupt();
            return StreamStatus.ERROR;
        }
        catch (Exception e) {
            LOGGER.warn("PIPELINEDEBUG [errorHandled] Exception caught — returning ERROR: {}", e.getClass().getName(), e);
            errorHandler.setProducerThrowable(e);
            return StreamStatus.ERROR;
        }
    }

    protected ChangeStreamIterable<BsonDocument> initChangeStream(MongoClient client, MongoDbOffsetContext offsetContext) {
        final ChangeStreamIterable<BsonDocument> stream = MongoUtils.openChangeStream(client, taskContext);

        if (connectorConfig.getCaptureMode().isFullUpdate()) {
            if (connectorConfig.getCaptureModeFullUpdateType().isPostImage()) {
                stream.fullDocument(FullDocument.WHEN_AVAILABLE);
            }
            else {
                stream.fullDocument(FullDocument.UPDATE_LOOKUP);
            }
        }
        if (connectorConfig.getCaptureMode().isIncludePreImage()) {
            stream.fullDocumentBeforeChange(FullDocumentBeforeChange.WHEN_AVAILABLE);
        }
        if (offsetContext.lastResumeToken() != null) {
            LOGGER.info("Resuming streaming from token '{}'", offsetContext.lastResumeToken());
            stream.resumeAfter(offsetContext.lastResumeTokenDoc());
        }
        else if (offsetContext.lastTimestamp() != null) {
            LOGGER.info("Resuming streaming from operation time '{}'", offsetContext.lastTimestamp());
            stream.startAtOperationTime(offsetContext.lastTimestamp());
        }
        else if (connectorConfig.startAtOperationTime().isPresent()) {
            LOGGER.info("Resuming streaming from explicit operation time '{}'", offsetContext.lastTimestamp());
            stream.startAtOperationTime(connectorConfig.startAtOperationTime().get());
        }

        if (connectorConfig.getCursorMaxAwaitTime() > 0) {
            stream.maxAwaitTime(connectorConfig.getCursorMaxAwaitTime(), TimeUnit.MILLISECONDS);
        }

        return stream;
    }

    protected MongoDbOffsetContext emptyOffsets(MongoDbConnectorConfig connectorConfig) {
        LOGGER.info("Initializing empty Offset context");
        return MongoDbOffsetContext.empty(connectorConfig);
    }

    /**
     * Indicates the status of event processing
     */
    protected enum StreamStatus {
        /**
         * Event successfully dispatched
         */
        DISPATCHED,
        /**
         * No event was dispatched and processing loop should advance to the next iteration immediately
         */
        NEXT,
        /**
         * An error occurred and processing loop should be terminated
         */
        ERROR,
    }
}
