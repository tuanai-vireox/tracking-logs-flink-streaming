package com.tracking.flink.transformer;

import com.tracking.flink.model.TrackingLog;
import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * Interface for transforming raw tracking log strings into TrackingLog objects.
 */
public interface LogTransformer {
    /**
     * Transforms raw log strings into TrackingLog objects.
     *
     * @param inputStream The input stream of raw log strings
     * @return The transformed stream of TrackingLog objects
     */
    DataStream<TrackingLog> transform(DataStream<String> inputStream);
}

