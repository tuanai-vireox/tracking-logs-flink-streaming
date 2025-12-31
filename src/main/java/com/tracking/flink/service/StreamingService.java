package com.tracking.flink.service;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Service interface for configuring and managing the Flink streaming pipeline.
 */
public interface StreamingService {
    /**
     * Configures the Flink streaming pipeline.
     *
     * @param env The Flink StreamExecutionEnvironment
     */
    void configurePipeline(StreamExecutionEnvironment env);
}

