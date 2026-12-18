package ma.enset.sd.kafkaanalytics.functions;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import ma.enset.sd.kafkaanalytics.model.PageAnalytics;
import ma.enset.sd.kafkaanalytics.model.PageEvent;
import ma.enset.sd.kafkaanalytics.services.AnalyticsStore;
import ma.enset.sd.kafkaanalytics.services.PageEventStore;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Window;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Les 4 fonctions Spring Cloud Stream de l'application (programmation fonctionnelle).
 *
 * <pre>
 *  page-events ──► pageEventsConsumer-in-0   (Consumer : stockage memoire + logs)
 *  pageEventsSupplier-out-0 ──► page-events  (Supplier : 1 PageEvent aleatoire / seconde)
 *  page-events ──► pageAnalytics-in-0        (Kafka Streams : comptage par page / fenetre de 5s)
 *  pageAnalytics-out-0 ──► page-analytics   (resultats agreges PageAnalytics)
 *  page-analytics ──► pageAnalyticsConsumer-in-0 (Consumer : AnalyticsStore + push SSE)
 * </pre>
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class PageEventFunctions {

    /** Pages simulees par le Supplier. */
    public static final List<String> PAGES = List.of("Accueil", "Produits", "Contact", "Panier", "Blog");

    /** Utilisateurs simules par le Supplier. */
    public static final List<String> USERS = List.of("u1", "u2", "u3", "u4", "u5");

    /** Taille de la fenetre tumbling de Kafka Streams : 5 secondes, sans periode de grace. */
    public static final Duration WINDOW_SIZE = Duration.ofSeconds(5);

    /** Nom du state store matérialise (compteurs par page et par fenetre). */
    public static final String ANALYTICS_STORE_NAME = "page-analytics-store";

    private final PageEventStore pageEventStore;
    private final AnalyticsStore analyticsStore;

    /**
     * Consumer du topic {@code page-events} (binding {@code pageEventsConsumer-in-0},
     * groupe {@code page-events-consumer-group}) : trace l'evenement et le stocke en memoire
     * pour l'endpoint {@code GET /api/pages/events}.
     */
    @Bean
    public Consumer<PageEvent> pageEventsConsumer() {
        return event -> {
            log.info("[page-events] evenement recu : id={} page={} userId={} timestamp={}",
                    event.getId(), event.getPage(), event.getUserId(), event.getTimestamp());
            pageEventStore.add(event);
        };
    }

    /**
     * Supplier du topic {@code page-events} (binding {@code pageEventsSupplier-out-0}) :
     * genere un {@link PageEvent} aleatoire a chaque interrogation (toutes les secondes
     * grace au poller configure dans {@code application.properties}).
     */
    @Bean
    public Supplier<PageEvent> pageEventsSupplier() {
        return () -> {
            PageEvent event = PageEvent.builder()
                    .id(UUID.randomUUID().toString())
                    .page(randomPage())
                    .userId(randomUser())
                    .timestamp(System.currentTimeMillis())
                    .build();
            log.debug("[page-events] evenement genere par le Supplier : {}", event);
            return event;
        };
    }

    /**
     * Traitement temps reel Kafka Streams (binding {@code pageAnalytics-in-0} -> {@code pageAnalytics-out-0}) :
     * <ol>
     *     <li>{@code selectKey} : la cle devient le nom de la page ;</li>
     *     <li>{@code groupByKey} : regroupement par page (avec repartitionnement Kafka Streams) ;</li>
     *     <li>{@code windowedBy(TimeWindows.ofSizeWithNoGrace(5s))} : fenetres tumbling de 5 secondes ;</li>
     *     <li>{@code count} : comptage des evenements par page et par fenetre dans le state store {@code page-analytics-store} ;</li>
     *     <li>{@code toStream().map(...)} : transformation de chaque compteur en {@link PageAnalytics}.</li>
     * </ol>
     */
    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, PageAnalytics>> pageAnalytics() {
        return input -> {
            Serde<PageEvent> pageEventSerde = new JsonSerde<>(PageEvent.class);
            return input
                    .selectKey((key, event) -> event == null ? null : event.getPage())
                    .groupByKey(Grouped.with(Serdes.String(), pageEventSerde))
                    .windowedBy(TimeWindows.ofSizeWithNoGrace(WINDOW_SIZE))
                    .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(ANALYTICS_STORE_NAME)
                            .withKeySerde(Serdes.String())
                            .withValueSerde(Serdes.Long()))
                    .toStream()
                    .map((windowedKey, count) -> KeyValue.pair(windowedKey.key(), toPageAnalytics(windowedKey, count)));
        };
    }

    /**
     * Consumer du topic {@code page-analytics} (binding {@code pageAnalyticsConsumer-in-0},
     * groupe {@code page-analytics-dashboard-group}) : stocke les resultats dans
     * {@link AnalyticsStore} qui les diffuse aussitot aux navigateurs via SSE.
     */
    @Bean
    public Consumer<PageAnalytics> pageAnalyticsConsumer() {
        return analytics -> {
            log.info("[page-analytics] resultat recu : page={} count={} fenetre=[{} -> {}]",
                    analytics.getPage(), analytics.getCount(),
                    Instant.ofEpochMilli(analytics.getWindowStart()),
                    Instant.ofEpochMilli(analytics.getWindowEnd()));
            analyticsStore.add(analytics);
        };
    }

    /** Transforme une cle fenetree + compteur en message {@link PageAnalytics}. */
    private static PageAnalytics toPageAnalytics(Windowed<String> windowedKey, long count) {
        Window window = windowedKey.window();
        return PageAnalytics.builder()
                .page(windowedKey.key())
                .count(count)
                .windowStart(window.startTime().toEpochMilli())
                .windowEnd(window.endTime().toEpochMilli())
                .timestamp(System.currentTimeMillis())
                .build();
    }

    static String randomPage() {
        return PAGES.get(ThreadLocalRandom.current().nextInt(PAGES.size()));
    }

    static String randomUser() {
        return USERS.get(ThreadLocalRandom.current().nextInt(USERS.size()));
    }
}
