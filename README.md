# Tracking Logs Flink Streaming Job

A Flink streaming application for processing tracking logs, built with Java, Gradle, and Dependency Injection (Guice). Designed to be deployed on Kubernetes using the Flink Operator.

## Features

- **Apache Flink 1.17** streaming job
- **Dependency Injection** using Google Guice
- **Kafka integration** for consuming and producing tracking logs
- **Data Transformation** - Parses JSON strings into TrackingLog objects
- **Data Enrichment** - Adds formatted timestamps, metadata, and user segments
- **Kafka Sink** - Writes enriched data back to Kafka
- **Kubernetes deployment** using Flink Operator
- **Gradle build system** for dependency management

## Pipeline Flow

```
Kafka Source (tracking-logs)
    ↓
Transform (JSON String → TrackingLog object)
    ↓
Enrich (Add timestamps, metadata, user segments)
    ↓
Kafka Sink (tracking-logs-enriched)
```

## Project Structure

```
.
├── src/
│   ├── main/
│   │   └── java/
│   │       └── com/tracking/flink/
│   │           ├── TrackingLogsStreamingJob.java    # Main entry point
│   │           ├── config/
│   │           │   └── FlinkModule.java             # Guice DI configuration
│   │           ├── model/
│   │           │   └── TrackingLog.java             # Data model
│   │           ├── service/
│   │           │   ├── StreamingService.java        # Service interface
│   │           │   └── impl/
│   │           │       └── StreamingServiceImpl.java # Service implementation
│   │           ├── transformer/
│   │           │   ├── LogTransformer.java          # Transformer interface
│   │           │   └── impl/
│   │           │       └── LogTransformerImpl.java  # JSON parsing implementation
│   │           ├── enricher/
│   │           │   ├── LogEnricher.java             # Enricher interface
│   │           │   └── impl/
│   │           │       └── LogEnricherImpl.java     # Enrichment implementation
│   │           └── processor/
│   │               ├── LogProcessor.java            # Processor interface
│   │               └── impl/
│   │                   └── LogProcessorImpl.java    # Processor implementation
├── k8s/                                              # Kubernetes manifests
│   ├── namespace.yaml
│   ├── service-account.yaml
│   ├── pvc.yaml
│   └── flink-deployment.yaml
├── build.gradle                                      # Gradle build configuration
├── Dockerfile                                        # Docker image definition
└── README.md
```

## Prerequisites

- **Java 11** or higher
- **Gradle 7.0+** (or use Gradle Wrapper - included in project)
- **Docker** (for building container images)
- **Kubernetes cluster** with Flink Operator installed
- **Kafka** cluster (for streaming data)

### Initial Setup

If you don't have the Gradle wrapper JAR file yet, you can either:

1. **Use existing Gradle installation** (if available):
   ```bash
   gradle wrapper
   ```

2. **Download the wrapper JAR manually**:
   The wrapper JAR will be automatically downloaded on first `./gradlew` execution.

## Building the Project

### 1. Build the JAR file

```bash
./gradlew build
```

The JAR file will be created at: `build/libs/tracking-logs-flink-streaming-1.0.0.jar`

### 2. Build Docker image

```bash
docker build -t tracking-logs-flink-streaming:1.0.0 .
```

## Local Development

### Running Locally

1. Make sure Kafka is running and accessible
2. Create Kafka topics:
   ```bash
   # Input topic
   kafka-topics --create --topic tracking-logs --bootstrap-server localhost:9092
   
   # Output topic
   kafka-topics --create --topic tracking-logs-enriched --bootstrap-server localhost:9092
   ```

3. Set environment variables:
   ```bash
   export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
   export KAFKA_INPUT_TOPIC=tracking-logs
   export KAFKA_OUTPUT_TOPIC=tracking-logs-enriched
   ```

4. Run the application:
   ```bash
   ./gradlew run
   ```

### Sample Input Data

The application expects JSON strings in the following format:
```json
{
  "eventId": "event-123",
  "userId": "user-456",
  "timestamp": 1234567890000,
  "eventType": "click",
  "properties": "{\"key\":\"value\"}"
}
```

### Testing

Run unit tests:
```bash
./gradlew test
```

## Dependency Injection

This project uses **Google Guice** for dependency injection. The DI configuration is defined in `FlinkModule.java`:

- `StreamingService` → `StreamingServiceImpl`
- `LogProcessor` → `LogProcessorImpl`

To add new dependencies:
1. Create interface and implementation
2. Add binding in `FlinkModule.configure()`
3. Inject dependencies using `@Inject` annotation

Example:
```java
@Inject
public MyService(MyDependency dependency) {
    this.dependency = dependency;
}
```

## Kubernetes Deployment with Flink Operator

### Prerequisites

1. **Install Flink Operator** in your Kubernetes cluster:
   ```bash
   kubectl apply -f https://github.com/apache/flink-kubernetes-operator/releases/download/v1.3.0/flink-kubernetes-operator-1.3.0.yaml
   ```

2. **Verify Flink Operator installation**:
   ```bash
   kubectl get pods -n flink-system
   ```

### Deployment Steps

1. **Create namespace and resources**:
   ```bash
   kubectl apply -f k8s/namespace.yaml
   kubectl apply -f k8s/service-account.yaml
   kubectl apply -f k8s/pvc.yaml
   ```

2. **Build and push Docker image** to your container registry:
   ```bash
   docker build -t your-registry/tracking-logs-flink-streaming:1.0.0 .
   docker push your-registry/tracking-logs-flink-streaming:1.0.0
   ```

3. **Update image reference** in `k8s/flink-deployment.yaml`:
   ```yaml
   spec:
     image: your-registry/tracking-logs-flink-streaming:1.0.0
   ```

4. **Configure environment variables** in `k8s/flink-deployment.yaml`:
   - `KAFKA_BOOTSTRAP_SERVERS`: Your Kafka bootstrap servers
   - `KAFKA_INPUT_TOPIC`: Your Kafka input topic name (default: `tracking-logs`)
   - `KAFKA_OUTPUT_TOPIC`: Your Kafka output topic name (default: `tracking-logs-enriched`)

5. **Deploy the Flink job**:
   ```bash
   kubectl apply -f k8s/flink-deployment.yaml
   ```

6. **Check deployment status**:
   ```bash
   kubectl get flinkdeployment -n flink
   kubectl get pods -n flink
   ```

7. **View Flink UI** (port-forward to access):
   ```bash
   kubectl port-forward -n flink svc/tracking-logs-streaming-job-rest 8081:8081
   ```
   Then open: http://localhost:8081

### Updating the Job

1. Build new JAR and Docker image
2. Update image tag in `flink-deployment.yaml`
3. Apply the updated deployment:
   ```bash
   kubectl apply -f k8s/flink-deployment.yaml
   ```

The Flink Operator will automatically handle the update.

### Scaling

Update the `taskManager.replicas` and `job.parallelism` in `k8s/flink-deployment.yaml`:

```yaml
taskManager:
  replicas: 4
job:
  parallelism: 4
```

Then apply the changes:
```bash
kubectl apply -f k8s/flink-deployment.yaml
```

### Monitoring

- **Flink UI**: Access via port-forward (see above)
- **Logs**: 
  ```bash
  kubectl logs -n flink -l app=tracking-logs-streaming
  ```
- **Job Manager logs**:
  ```bash
  kubectl logs -n flink tracking-logs-streaming-job-jobmanager-0
  ```

## Configuration

### Environment Variables

- `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker addresses (default: `localhost:9092`)
- `KAFKA_INPUT_TOPIC`: Kafka input topic for raw tracking logs (default: `tracking-logs`)
- `KAFKA_OUTPUT_TOPIC`: Kafka output topic for enriched tracking logs (default: `tracking-logs-enriched`)

### Flink Configuration

Flink settings can be adjusted in `k8s/flink-deployment.yaml` under `flinkConfiguration`:

```yaml
flinkConfiguration:
  taskmanager.numberOfTaskSlots: "2"
  parallelism.default: "2"
  state.backend: rocksdb
  state.checkpoints.dir: file:///checkpoints
```

## Customization

### Adding Custom Processing Logic

1. Modify `LogProcessorImpl.process()` method
2. Add new processors by implementing `LogProcessor` interface
3. Update `FlinkModule` to bind new processors

### Adding New Data Sources/Sinks

1. Add Flink connector dependency in `build.gradle`
2. Configure in `StreamingServiceImpl.configurePipeline()`
3. Use DI to inject configuration

## Troubleshooting

### Job fails to start
- Check Kafka connectivity
- Verify environment variables are set correctly
- Check Flink Operator logs: `kubectl logs -n flink-system -l app=flink-kubernetes-operator`

### No data processing
- Verify Kafka topic exists and has data
- Check consumer group configuration
- Review Flink job logs

### Resource issues
- Adjust memory/CPU in `flink-deployment.yaml`
- Check PVC storage availability

## License

This project is licensed under the Apache License 2.0.

