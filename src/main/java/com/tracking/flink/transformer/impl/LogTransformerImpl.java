package com.tracking.flink.transformer.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracking.flink.model.TrackingLog;
import com.tracking.flink.transformer.LogTransformer;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implementation of LogTransformer that parses JSON strings into TrackingLog objects.
 */
public class LogTransformerImpl implements LogTransformer {
    private static final Logger logger = LoggerFactory.getLogger(LogTransformerImpl.class);
    private final ObjectMapper objectMapper;

    public LogTransformerImpl() {
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public DataStream<TrackingLog> transform(DataStream<String> inputStream) {
        logger.info("Transforming raw log strings to TrackingLog objects");

        return inputStream
            .filter(new FilterFunction<String>() {
                @Override
                public boolean filter(String value) throws Exception {
                    // Filter out empty or null values
                    return value != null && !value.trim().isEmpty();
                }
            })
            .map(new MapFunction<String, TrackingLog>() {
                @Override
                public TrackingLog map(String value) throws Exception {
                    try {
                        // Parse JSON string to TrackingLog object
                        TrackingLog log = objectMapper.readValue(value, TrackingLog.class);
                        logger.debug("Transformed log entry: eventId={}, userId={}", 
                            log.getEventId(), log.getUserId());
                        return log;
                    } catch (Exception e) {
                        logger.error("Failed to parse log entry: {}", value, e);
                        // Return a default/error TrackingLog or throw exception based on requirements
                        // For now, we'll create a minimal TrackingLog with error indication
                        TrackingLog errorLog = new TrackingLog();
                        errorLog.setEventId("PARSE_ERROR");
                        errorLog.setProperties("Original: " + value + ", Error: " + e.getMessage());
                        return errorLog;
                    }
                }
            });
    }
}

