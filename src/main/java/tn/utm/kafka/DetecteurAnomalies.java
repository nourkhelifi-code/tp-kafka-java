package tn.utm.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;

import java.time.Duration;
import java.util.*;

public class DetecteurAnomalies {

    public static void main(String[] args) {
        // Consumer
        Properties cProps = new Properties();
        cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,  "localhost:9092");
        cProps.put(ConsumerConfig.GROUP_ID_CONFIG,           "alerte-1");
        cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,   StringDeserializer.class.getName());
        cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,  "earliest");
        cProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // Producer vers alertes-retours
        Properties pProps = new Properties();
        pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,        "localhost:9092");
        pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,     StringSerializer.class.getName());
        pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,   StringSerializer.class.getName());
        pProps.put(ProducerConfig.ACKS_CONFIG, "all");

        ObjectMapper mapper = new ObjectMapper();

        try (Consumer<String, String> consumer = new KafkaConsumer<>(cProps);
             Producer<String, String> producer = new KafkaProducer<>(pProps)) {

            consumer.subscribe(Collections.singletonList("pos-events"));
            System.out.println("🚨 DetecteurAnomalies démarré (groupe alerte-1)...");

            while (true) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, String> rec : records) {
                    try {
                        EvenementPOS evt = mapper.readValue(rec.value(), EvenementPOS.class);
                        if ("RETOUR".equals(evt.getType()) && evt.getMontant() > 200.0) {
                            System.out.printf("⚠️  ALERTE retour anormal : %s — %.2f DT%n",
                                    evt.getIdCaisse(), evt.getMontant());
                            producer.send(new ProducerRecord<>(
                                    "alertes-retours", evt.getVille(), rec.value()));
                        }
                    } catch (Exception e) {
                        System.err.println("Erreur parsing : " + e.getMessage());
                    }
                }

                if (!records.isEmpty()) consumer.commitSync();
            }
        }
    }
}