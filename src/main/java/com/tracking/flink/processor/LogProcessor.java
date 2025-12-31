package com.tracking.flink.processor;

import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * Interface for processing tracking logs in the Flink stream.
 */
public interface LogProcessor {
    /**
     * Processes the input stream of tracking logs.
     *
     * @param inputStream The input data stream
     * @return The processed data stream
     */
    DataStream<String> process(DataStream<String> inputStream);
}

