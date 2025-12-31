package com.tracking.flink.enricher;

import com.tracking.flink.model.TrackingLog;
import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * Interface for enriching TrackingLog objects with additional data.
 */
public interface LogEnricher {
    /**
     * Enriches TrackingLog objects with additional information.
     *
     * @param inputStream The input stream of TrackingLog objects
     * @return The enriched stream of TrackingLog objects
     */
    DataStream<TrackingLog> enrich(DataStream<TrackingLog> inputStream);
}

