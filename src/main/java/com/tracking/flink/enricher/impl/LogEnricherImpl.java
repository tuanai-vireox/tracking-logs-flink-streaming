package com.tracking.flink.enricher.impl;

import com.tracking.flink.enricher.LogEnricher;
import com.tracking.flink.model.TrackingLog;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

/**
 * Implementation of LogEnricher that adds enriched data to TrackingLog objects.
 * This includes formatted timestamps, additional metadata, etc.
 */
public class LogEnricherImpl implements LogEnricher {
    private static final Logger logger = LoggerFactory.getLogger(LogEnricherImpl.class);
    private static final DateTimeFormatter formatter = DateTimeFormatter
        .ofPattern("yyyy-MM-dd HH:mm:ss")
        .withZone(ZoneId.systemDefault());

    @Override
    public DataStream<TrackingLog> enrich(DataStream<TrackingLog> inputStream) {
        logger.info("Enriching TrackingLog objects with additional data");

        return inputStream.map(new MapFunction<TrackingLog, TrackingLog>() {
            @Override
            public TrackingLog map(TrackingLog log) throws Exception {
                // Enrich with formatted timestamp
                if (log.getTimestamp() != null) {
                    String formattedTimestamp = formatter.format(
                        Instant.ofEpochMilli(log.getTimestamp())
                    );
                    log.setEnrichedTimestamp(formattedTimestamp);
                } else {
                    log.setEnrichedTimestamp("N/A");
                }

                // Enrich with additional metadata
                StringBuilder enrichedData = new StringBuilder();
                enrichedData.append("EventType: ").append(log.getEventType() != null ? log.getEventType() : "UNKNOWN");
                enrichedData.append(", ProcessedAt: ").append(System.currentTimeMillis());
                
                // Add user segment or other enrichment logic here
                if (log.getUserId() != null && !log.getUserId().isEmpty()) {
                    enrichedData.append(", UserSegment: ").append(determineUserSegment(log.getUserId()));
                }

                log.setEnrichedData(enrichedData.toString());

                logger.debug("Enriched log entry: eventId={}, enrichedTimestamp={}", 
                    log.getEventId(), log.getEnrichedTimestamp());

                return log;
            }

            /**
             * Example enrichment logic: determine user segment based on userId.
             * This is a placeholder - replace with your actual enrichment logic.
             */
            private String determineUserSegment(String userId) {
                // Example: simple hash-based segmentation
                int hash = userId.hashCode();
                if (hash % 3 == 0) {
                    return "PREMIUM";
                } else if (hash % 3 == 1) {
                    return "STANDARD";
                } else {
                    return "BASIC";
                }
            }
        });
    }
}

