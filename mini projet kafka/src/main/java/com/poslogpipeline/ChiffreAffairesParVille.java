package com.poslogpipeline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Consomme les evenements et calcule le CA par ville.
 */
public class ChiffreAffairesParVille {
    private final AppConfig config;
    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<String, Double> caParVille = new HashMap<>();

    public ChiffreAffairesParVille(AppConfig config) {
        this.config = config;
    }

    public void run() throws Exception {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ca-1");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        long lastPrint = System.currentTimeMillis();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(config.topicEvents));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                // Traite le batch recu, puis commit manuel.
                records.forEach(record -> processRecord(record.value()));

                if (!records.isEmpty()) {
                    consumer.commitSync();
                }

                long now = System.currentTimeMillis();
                if (now - lastPrint >= 5000) {
                    printTotals();
                    lastPrint = now;
                }
            }
        }
    }

    private void processRecord(String json) {
        try {
            JsonNode node = mapper.readTree(json);
            String type = node.path("type").asText();
            String ville = node.path("ville").asText();
            double montant = node.path("montant").asDouble(0.0);

            if ("VENTE".equals(type)) {
                caParVille.merge(ville, montant, Double::sum);
            } else if ("RETOUR".equals(type)) {
                caParVille.merge(ville, -montant, Double::sum);
            }
        } catch (Exception e) {
            System.err.println("Erreur de parsing JSON: " + e.getMessage());
        }
    }

    private void printTotals() {
        System.out.println("---- Chiffre d'affaires par ville ----");
        if (caParVille.isEmpty()) {
            System.out.println("(aucune donnee)");
            return;
        }
        caParVille.forEach((ville, ca) -> System.out.printf("%s -> %.2f DT%n", ville, ca));
    }
}
