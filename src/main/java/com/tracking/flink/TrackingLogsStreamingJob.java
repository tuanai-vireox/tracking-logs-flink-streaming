package com.tracking.flink;

import com.google.inject.Guice;
import com.google.inject.Injector;
import com.tracking.flink.config.FlinkModule;
import com.tracking.flink.service.StreamingService;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Main entry point for the Tracking Logs Flink Streaming Job.
 * Uses Dependency Injection (Guice) for configuration and service management.
 */
public class TrackingLogsStreamingJob {
    private static final Logger logger = LoggerFactory.getLogger(TrackingLogsStreamingJob.class);

    public static void main(String[] args) throws Exception {
        logger.info("Starting Tracking Logs Flink Streaming Job");

        // Initialize Dependency Injection
        Injector injector = Guice.createInjector(new FlinkModule());

        // Get the streaming service from DI container
        StreamingService streamingService = injector.getInstance(StreamingService.class);

        // Create Flink execution environment
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Configure the streaming pipeline
        streamingService.configurePipeline(env);

        // Execute the job
        env.execute("Tracking Logs Streaming Job");
    }
}

