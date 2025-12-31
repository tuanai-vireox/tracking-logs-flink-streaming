FROM flink:1.17.1-scala_2.12-java11

# Copy the JAR file to Flink's lib directory
COPY build/libs/tracking-logs-flink-streaming-1.0.0.jar /opt/flink/usrlib/

# Set the working directory
WORKDIR /opt/flink

# Expose Flink ports
EXPOSE 8081 6123

