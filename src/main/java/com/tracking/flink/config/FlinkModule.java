package com.tracking.flink.config;

import com.google.inject.AbstractModule;
import com.tracking.flink.service.StreamingService;
import com.tracking.flink.service.impl.StreamingServiceImpl;
import com.tracking.flink.processor.LogProcessor;
import com.tracking.flink.processor.impl.LogProcessorImpl;

/**
 * Guice module for dependency injection configuration.
 * Binds interfaces to their implementations.
 */
public class FlinkModule extends AbstractModule {
    @Override
    protected void configure() {
        // Bind service interfaces to implementations
        bind(StreamingService.class).to(StreamingServiceImpl.class);
        bind(LogProcessor.class).to(LogProcessorImpl.class);
    }
}

