package com.tracking.flink.processor;

import com.tracking.flink.processor.impl.LogProcessorImpl;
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
        LogProcessor processor = new LogProcessorImpl();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        DataStream<String> inputStream = env.fromElements("test log entry");
        DataStream<String> processedStream = processor.process(inputStream);
        
        assertNotNull(processedStream);
    }
}

