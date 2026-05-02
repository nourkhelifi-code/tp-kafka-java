package tn.utm.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.*;

public class SimulateurCaisse {

    static final String[] VILLES = {"Tunis", "Sousse", "Sfax", "Bizerte", "Gabes"};
    static final String[] PRODUITS = {"pain","lait","fromage","eau","café","sucre","huile"};
    static final Random RNG = new Random();

    public static void main(String[] args) throws Exception {
        String idCaisse = "CAISSE-" + (args.length > 0 ? args[0] : "01");
        String ville    = VILLES[RNG.nextInt(VILLES.length)];

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        ObjectMapper mapper = new ObjectMapper();

        System.out.printf("🏪 Caisse %s démarrée — ville : %s%n", idCaisse, ville);

        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            while (true) {
                String type = choisirType();
                double montant = (type.equals("OUVERTURE")) ? 0.0
                        : Math.round((5 + RNG.nextDouble() * 495) * 100.0) / 100.0;

                List<String> produits = new ArrayList<>();
                if (!type.equals("OUVERTURE")) {
                    int n = 1 + RNG.nextInt(4);
                    for (int i = 0; i < n; i++)
                        produits.add(PRODUITS[RNG.nextInt(PRODUITS.length)]);
                }

                EvenementPOS evt = new EvenementPOS(
                        type, idCaisse, ville,
                        Instant.now().toString(),
                        montant, produits);

                String json = mapper.writeValueAsString(evt);

                producer.send(new ProducerRecord<>("pos-events", ville, json),
                    (meta, ex) -> {
                        if (ex != null) System.err.println("Erreur : " + ex.getMessage());
                        else System.out.printf("  ✓ envoyé → partition=%d offset=%d | %s%n",
                                meta.partition(), meta.offset(), evt.toString());
                    });

                Thread.sleep(100 + RNG.nextInt(400));
            }
        }
    }

    static String choisirType() {
        int r = RNG.nextInt(10);
        if (r < 7) return "VENTE";
        if (r < 8) return "RETOUR";
        return "OUVERTURE";
    }
}