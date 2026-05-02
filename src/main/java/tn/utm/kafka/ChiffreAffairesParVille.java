package tn.utm.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;

public class ChiffreAffairesParVille {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,  "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG,           "ca-1");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,   StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,  "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        ObjectMapper mapper = new ObjectMapper();
        Map<String, Double> caParVille = new HashMap<>();
        long derniereAffichage = System.currentTimeMillis();

        try (Consumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList("pos-events"));
            System.out.println("📊 ChiffreAffaires démarré (groupe ca-1)...");

            while (true) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, String> rec : records) {
                    try {
                        EvenementPOS evt = mapper.readValue(rec.value(), EvenementPOS.class);
                        if ("VENTE".equals(evt.getType())) {
                            caParVille.merge(evt.getVille(),  evt.getMontant(), Double::sum);
                        } else if ("RETOUR".equals(evt.getType())) {
                            caParVille.merge(evt.getVille(), -evt.getMontant(), Double::sum);
                        }
                    } catch (Exception e) {
                        System.err.println("Erreur parsing : " + e.getMessage());
                    }
                }

                if (!records.isEmpty()) consumer.commitSync();

                // Affichage toutes les 5 secondes
                if (System.currentTimeMillis() - derniereAffichage >= 5000) {
                    System.out.println("\n====== CA par ville ======");
                    caParVille.entrySet().stream()
                        .sorted(Map.Entry.<String,Double>comparingByValue().reversed())
                        .forEach(e -> System.out.printf("  %-10s : %10.2f DT%n",
                                e.getKey(), e.getValue()));
                    System.out.println("==========================");
                    derniereAffichage = System.currentTimeMillis();
                }
            }
        }
    }
}