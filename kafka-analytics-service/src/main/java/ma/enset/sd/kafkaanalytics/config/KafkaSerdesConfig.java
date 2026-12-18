package ma.enset.sd.kafkaanalytics.config;

import ma.enset.sd.kafkaanalytics.model.PageAnalytics;
import ma.enset.sd.kafkaanalytics.model.PageEvent;
import org.apache.kafka.common.serialization.Serde;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

/**
 * Serdes JSON explicites pour le binder Kafka Streams (Spring Cloud Stream 4.2).
 *
 * <p>Lorsqu'un bean {@code Serde<T>} est present dans le contexte, le binder Kafka Streams
 * le selectionne automatiquement pour les types generiques du {@code KStream} :</p>
 * <ul>
 *     <li>{@code Serde<PageEvent>} pour la valeur du flux d'entree {@code pageAnalytics-in-0} (deserialisation) ;</li>
 *     <li>{@code Serde<PageAnalytics>} pour la valeur du flux de sortie {@code pageAnalytics-out-0} (serialisation).</li>
 * </ul>
 *
 * <p>Cela evite toute ambiguite liee au {@code JsonSerde} par defaut (qui ne connait pas le type cible)
 * et garantit que les enregistrements sont bien des instances de {@code PageEvent} / {@code PageAnalytics}.</p>
 */
@Configuration
public class KafkaSerdesConfig {

    @Bean
    public Serde<PageEvent> pageEventSerde() {
        return new JsonSerde<>(PageEvent.class);
    }

    @Bean
    public Serde<PageAnalytics> pageAnalyticsSerde() {
        return new JsonSerde<>(PageAnalytics.class);
    }
}
