package com.tracking.flink.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Model class representing a tracking log event.
 */
public class TrackingLog {
    @JsonProperty("eventId")
    private String eventId;

    @JsonProperty("userId")
    private String userId;

    @JsonProperty("timestamp")
    private Long timestamp;

    @JsonProperty("eventType")
    private String eventType;

    @JsonProperty("properties")
    private String properties;

    // Enriched fields
    @JsonProperty("enrichedTimestamp")
    private String enrichedTimestamp;

    @JsonProperty("enrichedData")
    private String enrichedData;

    public TrackingLog() {
    }

    public TrackingLog(String eventId, String userId, Long timestamp, String eventType, String properties) {
        this.eventId = eventId;
        this.userId = userId;
        this.timestamp = timestamp;
        this.eventType = eventType;
        this.properties = properties;
    }

    // Getters and Setters
    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public Long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getProperties() {
        return properties;
    }

    public void setProperties(String properties) {
        this.properties = properties;
    }

    public String getEnrichedTimestamp() {
        return enrichedTimestamp;
    }

    public void setEnrichedTimestamp(String enrichedTimestamp) {
        this.enrichedTimestamp = enrichedTimestamp;
    }

    public String getEnrichedData() {
        return enrichedData;
    }

    public void setEnrichedData(String enrichedData) {
        this.enrichedData = enrichedData;
    }
}

