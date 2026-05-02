package com.poslogpipeline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/**
 * Detecte les retours anormaux et publie dans un topic d'alertes.
 */
public class DetecteurAnomalies {
    private final AppConfig config;
    private final ObjectMapper mapper = new ObjectMapper();

    public DetecteurAnomalies(AppConfig config) {
        this.config = config;
    }

    public void run() throws Exception {
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "alerte-1");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
             KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {

            consumer.subscribe(Collections.singletonList(config.topicEvents));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                // Publie une alerte pour chaque retour > 200.
                records.forEach(record -> checkAndPublish(record.value(), producer));

                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        }
    }

    private void checkAndPublish(String json, KafkaProducer<String, String> producer) {
        try {
            JsonNode node = mapper.readTree(json);
            String type = node.path("type").asText();
            double montant = node.path("montant").asDouble(0.0);

            if ("RETOUR".equals(type) && montant > 200.0) {
                ProducerRecord<String, String> alert = new ProducerRecord<>(config.topicAlertes, json);
                producer.send(alert);
            }
        } catch (Exception e) {
            System.err.println("Erreur de parsing JSON: " + e.getMessage());
        }
    }
}
