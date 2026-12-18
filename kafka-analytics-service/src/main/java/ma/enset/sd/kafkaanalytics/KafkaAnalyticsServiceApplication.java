package ma.enset.sd.kafkaanalytics;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Activite Pratique N3 - Kafka, Spring Cloud Stream et Kafka Streams.
 *
 * <p>Cette application Spring Boot (port 8085) regroupe dans un meme processus :</p>
 * <ul>
 *     <li>un service <b>Producer</b> REST qui publie des {@code PageEvent} via {@link org.springframework.cloud.stream.function.StreamBridge} ;</li>
 *     <li>un service <b>Consumer</b> qui ecoute le topic {@code page-events} et stocke les evenements en memoire ;</li>
 *     <li>un service <b>Supplier</b> qui genere un {@code PageEvent} aleatoire toutes les secondes ;</li>
 *     <li>un service <b>Data Analytics temps reel</b> (Kafka Streams) qui compte les vues par page sur des fenetres de 5 secondes ;</li>
 *     <li>un <b>tableau de bord web</b> (page statique + Server-Sent Events) qui affiche les resultats en direct.</li>
 * </ul>
 */
@SpringBootApplication
public class KafkaAnalyticsServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaAnalyticsServiceApplication.class, args);
    }
}
