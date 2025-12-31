package com.tracking.flink.processor;

import com.tracking.flink.model.TrackingLog;
import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * Interface for processing tracking logs in the Flink stream.
 * Handles transformation and enrichment of tracking logs.
 */
public interface LogProcessor {
    /**
     * Processes the input stream of tracking logs by transforming and enriching them.
     *
     * @param inputStream The input data stream of raw log strings
     * @return The processed stream of enriched TrackingLog objects
     */
    DataStream<TrackingLog> process(DataStream<String> inputStream);
}

