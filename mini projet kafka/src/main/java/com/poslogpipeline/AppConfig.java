package com.poslogpipeline;

import java.util.Locale;

/**
 * Centralise la configuration chargee depuis les variables d'environnement.
 */
public final class AppConfig {
    public static final String DEFAULT_BOOTSTRAP = "localhost:9092";
    public static final String DEFAULT_TOPIC_EVENTS = "pos-events";
    public static final String DEFAULT_TOPIC_ALERTES = "alertes-retours";

    public final String bootstrapServers;
    public final String topicEvents;
    public final String topicAlertes;

    private AppConfig(String bootstrapServers, String topicEvents, String topicAlertes) {
        this.bootstrapServers = bootstrapServers;
        this.topicEvents = topicEvents;
        this.topicAlertes = topicAlertes;
    }

    public static AppConfig load() {
        String bootstrap = envOrDefault("BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP);
        String events = envOrDefault("TOPIC_EVENTS", DEFAULT_TOPIC_EVENTS);
        String alertes = envOrDefault("TOPIC_ALERTES", DEFAULT_TOPIC_ALERTES);
        return new AppConfig(bootstrap, events, alertes);
    }

    public static String normalizeArg(String arg) {
        if (arg == null) {
            return "";
        }
        return arg.trim().toLowerCase(Locale.ROOT);
    }

    private static String envOrDefault(String key, String defaultValue) {
        String value = System.getenv(key);
        if (value == null || value.trim().isEmpty()) {
            return defaultValue;
        }
        return value.trim();
    }
}
