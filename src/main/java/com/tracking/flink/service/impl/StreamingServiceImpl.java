package com.tracking.flink.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import com.tracking.flink.model.TrackingLog;
import com.tracking.flink.processor.LogProcessor;
import com.tracking.flink.service.StreamingService;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Implementation of StreamingService that configures the Flink pipeline.
 * Uses Dependency Injection to get LogProcessor.
 * Pipeline: Kafka Source -> Transform -> Enrich -> Kafka Sink
 */
public class StreamingServiceImpl implements StreamingService {
    private static final Logger logger = LoggerFactory.getLogger(StreamingServiceImpl.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    private final LogProcessor logProcessor;

    @Inject
    public StreamingServiceImpl(LogProcessor logProcessor) {
        this.logProcessor = logProcessor;
    }

    @Override
    public void configurePipeline(StreamExecutionEnvironment env) {
        logger.info("Configuring Flink streaming pipeline: Kafka Source -> Transform -> Enrich -> Kafka Sink");

        // Configure Kafka consumer properties
        Properties kafkaConsumerProps = new Properties();
        kafkaConsumerProps.setProperty("bootstrap.servers", getKafkaBootstrapServers());
        kafkaConsumerProps.setProperty("group.id", "tracking-logs-consumer-group");
        kafkaConsumerProps.setProperty("auto.offset.reset", "latest");
        kafkaConsumerProps.setProperty("enable.auto.commit", "true");

        // Create Kafka consumer (source)
        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
            getKafkaInputTopic(),
            new SimpleStringSchema(),
            kafkaConsumerProps
        );

        // Add Kafka source to the environment
        DataStreamSource<String> sourceStream = env.addSource(kafkaConsumer);
        logger.info("Kafka source configured: topic={}", getKafkaInputTopic());

        // Process the stream: Transform -> Enrich
        DataStream<TrackingLog> processedStream = logProcessor.process(sourceStream);
        logger.info("Processing pipeline configured: transform -> enrich");

        // Convert TrackingLog back to JSON string for Kafka sink
        DataStream<String> jsonStream = processedStream.map(new MapFunction<TrackingLog, String>() {
            @Override
            public String map(TrackingLog trackingLog) throws Exception {
                try {
                    String json = objectMapper.writeValueAsString(trackingLog);
                    logger.debug("Serialized TrackingLog to JSON: eventId={}", trackingLog.getEventId());
                    return json;
                } catch (Exception e) {
                    logger.error("Failed to serialize TrackingLog to JSON: eventId={}", 
                        trackingLog.getEventId(), e);
                    throw e;
                }
            }
        });

        // Configure Kafka producer properties
        Properties kafkaProducerProps = new Properties();
        kafkaProducerProps.setProperty("bootstrap.servers", getKafkaBootstrapServers());
        kafkaProducerProps.setProperty("acks", "all");
        kafkaProducerProps.setProperty("retries", "3");
        kafkaProducerProps.setProperty("batch.size", "16384");
        kafkaProducerProps.setProperty("linger.ms", "1");
        kafkaProducerProps.setProperty("buffer.memory", "33554432");

        // Create Kafka producer (sink)
        FlinkKafkaProducer<String> kafkaProducer = new FlinkKafkaProducer<>(
            getKafkaOutputTopic(),
            new SimpleStringSchema(),
            kafkaProducerProps
        );

        // Set delivery semantics
        kafkaProducer.setWriteTimestampToKafka(true);

        // Add Kafka sink
        jsonStream.addSink(kafkaProducer);
        logger.info("Kafka sink configured: topic={}", getKafkaOutputTopic());

        logger.info("Pipeline configuration completed: Kafka Source -> Transform -> Enrich -> Kafka Sink");
    }

    private String getKafkaBootstrapServers() {
        return System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    }

    private String getKafkaInputTopic() {
        return System.getenv().getOrDefault("KAFKA_INPUT_TOPIC", "tracking-logs");
    }

    private String getKafkaOutputTopic() {
        return System.getenv().getOrDefault("KAFKA_OUTPUT_TOPIC", "tracking-logs-enriched");
    }
}

