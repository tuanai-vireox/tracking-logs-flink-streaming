package com.tracking.flink.processor;

import com.tracking.flink.enricher.LogEnricher;
import com.tracking.flink.enricher.impl.LogEnricherImpl;
import com.tracking.flink.model.TrackingLog;
import com.tracking.flink.processor.impl.LogProcessorImpl;
import com.tracking.flink.transformer.LogTransformer;
import com.tracking.flink.transformer.impl.LogTransformerImpl;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Unit tests for LogProcessor.
 */
public class LogProcessorTest {

    @Test
    public void testLogProcessor() {
        LogTransformer transformer = new LogTransformerImpl();
        LogEnricher enricher = new LogEnricherImpl();
        LogProcessor processor = new LogProcessorImpl(transformer, enricher);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        DataStream<String> inputStream = env.fromElements(
            "{\"eventId\":\"test-1\",\"userId\":\"user-1\",\"timestamp\":1234567890,\"eventType\":\"click\",\"properties\":\"{}\"}"
        );
        DataStream<TrackingLog> processedStream = processor.process(inputStream);
        
        assertNotNull(processedStream);
    }
}

