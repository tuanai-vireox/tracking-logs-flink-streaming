package com.tracking.flink.processor.impl;

import com.google.inject.Inject;
import com.tracking.flink.enricher.LogEnricher;
import com.tracking.flink.model.TrackingLog;
import com.tracking.flink.processor.LogProcessor;
import com.tracking.flink.transformer.LogTransformer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implementation of LogProcessor that processes tracking logs.
 * Chains transformation and enrichment steps using Dependency Injection.
 */
public class LogProcessorImpl implements LogProcessor {
    private static final Logger logger = LoggerFactory.getLogger(LogProcessorImpl.class);

    private final LogTransformer transformer;
    private final LogEnricher enricher;

    @Inject
    public LogProcessorImpl(LogTransformer transformer, LogEnricher enricher) {
        this.transformer = transformer;
        this.enricher = enricher;
    }

    @Override
    public DataStream<TrackingLog> process(DataStream<String> inputStream) {
        logger.info("Processing tracking logs stream: transform -> enrich");

        // Step 1: Transform raw strings to TrackingLog objects
        DataStream<TrackingLog> transformedStream = transformer.transform(inputStream);

        // Step 2: Enrich TrackingLog objects with additional data
        DataStream<TrackingLog> enrichedStream = enricher.enrich(transformedStream);

        logger.info("Completed processing pipeline: transform -> enrich");
        return enrichedStream;
    }
}

