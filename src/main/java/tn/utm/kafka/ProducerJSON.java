package tn.utm.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Arrays;
import java.util.Properties;

public class ProducerJSON {
    public static void main(String[] args) throws Exception {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        ObjectMapper mapper = new ObjectMapper();

        try (Producer<String, String> producer = new KafkaProducer<>(props)) {

            Commande[] commandes = {
                new Commande("CMD-001", "2026-05-02", Arrays.asList("pain", "lait"), 3.5),
                new Commande("CMD-002", "2026-05-02", Arrays.asList("ordinateur", "souris"), 850.0),
                new Commande("CMD-003", "2026-05-02", Arrays.asList("chemise", "pantalon"), 120.0),
                new Commande("CMD-004", "2026-05-02", Arrays.asList("cafe", "sucre", "the"), 15.5),
                new Commande("CMD-005", "2026-05-02", Arrays.asList("telephone"), 650.0)
            };

            for (Commande cmd : commandes) {
                String json = mapper.writeValueAsString(cmd);
                ProducerRecord<String, String> record =
                    new ProducerRecord<>("commandes", cmd.getId(), json);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Echec : " + exception.getMessage());
                    } else {
                        System.out.printf("Envoye partition=%d, offset=%d, id=%s%n",
                            metadata.partition(), metadata.offset(), cmd.getId());
                    }
                });
            }
            producer.flush();
            System.out.println("Toutes les commandes envoyees !");
        }
    }
}