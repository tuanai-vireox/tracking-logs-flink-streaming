package com.tracking.flink.config;

import com.google.inject.AbstractModule;
import com.tracking.flink.service.StreamingService;
import com.tracking.flink.service.impl.StreamingServiceImpl;
import com.tracking.flink.processor.LogProcessor;
import com.tracking.flink.processor.impl.LogProcessorImpl;
import com.tracking.flink.transformer.LogTransformer;
import com.tracking.flink.transformer.impl.LogTransformerImpl;
import com.tracking.flink.enricher.LogEnricher;
import com.tracking.flink.enricher.impl.LogEnricherImpl;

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
        
        // Bind transformer and enricher
        bind(LogTransformer.class).to(LogTransformerImpl.class);
        bind(LogEnricher.class).to(LogEnricherImpl.class);
    }
}

