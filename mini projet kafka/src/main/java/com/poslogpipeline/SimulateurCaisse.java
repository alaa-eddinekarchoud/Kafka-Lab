package com.poslogpipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;

/**
 * Simule une caisse POS et publie des evenements en continu.
 */
public class SimulateurCaisse {
    private static final List<String> VILLES = Arrays.asList("Tunis", "Sousse", "Moknine", "Bizerte", "Gabes");
    private static final List<String> PRODUITS = Arrays.asList("pain", "lait", "fromage", "tomate", "pates");

    private final AppConfig config;
    private final Random random = new Random();
    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();

    public SimulateurCaisse(AppConfig config) {
        this.config = config;
    }

    public void run() throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        String idCaisse = "CAISSE-" + UUID.randomUUID();

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            while (true) {
                PosEvent event = randomEvent(idCaisse);
                String payload = mapper.writeValueAsString(event);
                ProducerRecord<String, String> record = new ProducerRecord<>(config.topicEvents, event.ville, payload);
                producer.send(record);

                int delay = 100 + random.nextInt(401);
                Thread.sleep(delay);
            }
        }
    }

    private PosEvent randomEvent(String idCaisse) {
        String ville = VILLES.get(random.nextInt(VILLES.size()));
        double pick = random.nextDouble();
        String type;
        if (pick < 0.7) {
            type = "VENTE";
        } else if (pick < 0.8) {
            type = "RETOUR";
        } else {
            type = "OUVERTURE";
        }

        double montant = 0.0;
        if (!"OUVERTURE".equals(type)) {
            montant = 5 + (495 * random.nextDouble());
        }

        List<String> produits = Arrays.asList(
                PRODUITS.get(random.nextInt(PRODUITS.size())),
                PRODUITS.get(random.nextInt(PRODUITS.size()))
        );

        return new PosEvent(type, idCaisse, ville, Instant.now(), montant, produits);
    }
}
