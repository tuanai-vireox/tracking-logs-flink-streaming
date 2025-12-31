package com.tracking.flink.service.impl;

import com.google.inject.Inject;
import com.tracking.flink.processor.LogProcessor;
import com.tracking.flink.service.StreamingService;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Implementation of StreamingService that configures the Flink pipeline.
 * Uses Dependency Injection to get LogProcessor.
 */
public class StreamingServiceImpl implements StreamingService {
    private static final Logger logger = LoggerFactory.getLogger(StreamingServiceImpl.class);

    private final LogProcessor logProcessor;

    @Inject
    public StreamingServiceImpl(LogProcessor logProcessor) {
        this.logProcessor = logProcessor;
    }

    @Override
    public void configurePipeline(StreamExecutionEnvironment env) {
        logger.info("Configuring Flink streaming pipeline");

        // Configure Kafka consumer properties
        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", getKafkaBootstrapServers());
        kafkaProps.setProperty("group.id", "tracking-logs-consumer-group");
        kafkaProps.setProperty("auto.offset.reset", "latest");

        // Create Kafka consumer
        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
            getKafkaTopic(),
            new SimpleStringSchema(),
            kafkaProps
        );

        // Add Kafka source to the environment
        DataStreamSource<String> sourceStream = env.addSource(kafkaConsumer);

        // Process the stream using injected LogProcessor
        DataStream<String> processedStream = logProcessor.process(sourceStream);

        // Sink the processed data (you can customize this)
        processedStream.print();

        logger.info("Pipeline configuration completed");
    }

    private String getKafkaBootstrapServers() {
        return System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    }

    private String getKafkaTopic() {
        return System.getenv().getOrDefault("KAFKA_TOPIC", "tracking-logs");
    }
}

