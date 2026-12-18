package ma.enset.sd.kafkaanalytics.functions;

import com.fasterxml.jackson.databind.ObjectMapper;
import ma.enset.sd.kafkaanalytics.model.PageAnalytics;
import ma.enset.sd.kafkaanalytics.model.PageEvent;
import ma.enset.sd.kafkaanalytics.services.AnalyticsStore;
import ma.enset.sd.kafkaanalytics.services.PageEventStore;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests unitaires des fonctions Spring Cloud Stream et de la topologie Kafka Streams.
 *
 * <p>Aucun broker Kafka n'est demarre : la topologie est verifiee en memoire avec le
 * {@link TopologyTestDriver} de {@code kafka-streams-test-utils}.</p>
 */
class PageEventFunctionsTest {

    private final PageEventStore pageEventStore = new PageEventStore(50);
    private final AnalyticsStore analyticsStore = new AnalyticsStore(new ObjectMapper(), 100);
    private final PageEventFunctions functions = new PageEventFunctions(pageEventStore, analyticsStore);

    private static PageEvent pageEvent(String page, long timestamp) {
        return PageEvent.builder()
                .id(UUID.randomUUID().toString())
                .page(page)
                .userId("u1")
                .timestamp(timestamp)
                .build();
    }

    @Test
    void pageEventsConsumerShouldStoreReceivedEvents() {
        PageEvent event = pageEvent("Accueil", 1234L);

        functions.pageEventsConsumer().accept(event);

        assertThat(pageEventStore.getLatest()).containsExactly(event);
    }

    @Test
    void pageAnalyticsConsumerShouldStoreReceivedAnalytics() {
        PageAnalytics analytics = PageAnalytics.builder()
                .page("Blog").count(3).windowStart(0).windowEnd(5000).timestamp(5100).build();

        functions.pageAnalyticsConsumer().accept(analytics);

        assertThat(analyticsStore.getLatest()).containsExactly(analytics);
        assertThat(analyticsStore.getHistory()).containsExactly(analytics);
    }

    @Test
    void pageEventsSupplierShouldGenerateValidRandomEvents() {
        Set<String> pages = new HashSet<>();
        Set<String> users = new HashSet<>();
        Set<String> ids = new HashSet<>();
        long before = System.currentTimeMillis();

        for (int i = 0; i < 500; i++) {
            PageEvent event = functions.pageEventsSupplier().get();
            assertThat(event).isNotNull();
            assertThat(event.getId()).isNotBlank();
            ids.add(event.getId());
            assertThat(UUID.fromString(event.getId())).isNotNull();
            assertThat(PageEventFunctions.PAGES).contains(event.getPage());
            assertThat(PageEventFunctions.USERS).contains(event.getUserId());
            assertThat(event.getTimestamp()).isBetween(before, System.currentTimeMillis());
            pages.add(event.getPage());
            users.add(event.getUserId());
        }

        assertThat(ids).hasSize(500);
        assertThat(pages).containsExactlyInAnyOrderElementsOf(PageEventFunctions.PAGES);
        assertThat(users).containsExactlyInAnyOrderElementsOf(PageEventFunctions.USERS);
    }

    @Test
    void pageAnalyticsTopologyShouldCountEventsPerPageInTumblingFiveSecondWindows() {
        // Construction de la topologie en reutilisant exactement la fonction bean pageAnalytics()
        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, PageEvent> input = builder.stream("page-events",
                Consumed.with(Serdes.String(), new JsonSerde<>(PageEvent.class)));
        KStream<String, PageAnalytics> output = functions.pageAnalytics().apply(input);
        output.to("page-analytics", Produced.with(Serdes.String(), new JsonSerde<>(PageAnalytics.class)));
        Topology topology = builder.build();

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "page-analytics-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, JsonSerde.class);
        // Cache desactive pour observer chaque mise a jour du compteur
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);

        try (TopologyTestDriver driver = new TopologyTestDriver(topology, props)) {
            TestInputTopic<String, PageEvent> inputTopic = driver.createInputTopic(
                    "page-events", new StringSerializer(), new JsonSerializer<>());
            TestOutputTopic<String, PageAnalytics> outputTopic = driver.createOutputTopic(
                    "page-analytics", new StringDeserializer(), new JsonDeserializer<>(PageAnalytics.class));

            // Fenetre [0, 5000) : 3 vues Accueil (cles d'entree volontairement differentes), 1 vue Produits
            inputTopic.pipeInput("cle-1", pageEvent("Accueil", 1_000L), 1_000L);
            inputTopic.pipeInput("cle-2", pageEvent("Accueil", 2_500L), 2_500L);
            inputTopic.pipeInput("cle-3", pageEvent("Produits", 3_000L), 3_000L);
            inputTopic.pipeInput("cle-4", pageEvent("Accueil", 4_999L), 4_999L);
            // Nouvelle fenetre [5000, 10000) : 1 seule vue Accueil
            inputTopic.pipeInput("cle-5", pageEvent("Accueil", 5_000L), 5_000L);

            List<KeyValue<String, PageAnalytics>> results = outputTopic.readKeyValuesToList();

            // 5 enregistrements d'entree -> 5 mises a jour emises (cache desactive)
            assertThat(results).hasSize(5);

            // La cle de sortie est toujours le nom de la page (selectKey + groupByKey)
            assertThat(results).allSatisfy(kv -> {
                assertThat(kv.key).isEqualTo(kv.value.getPage());
                assertThat(kv.value.getCount()).isPositive();
                assertThat(kv.value.getTimestamp()).isPositive();
                assertThat(kv.value.getWindowEnd() - kv.value.getWindowStart()).isEqualTo(5_000L);
            });

            // Fenetre [0, 5000) : dernier compteur Accueil = 3, Produits = 1
            PageAnalytics accueilFenetre1 = dernierResultat(results, "Accueil", 0L);
            assertThat(accueilFenetre1).isNotNull();
            assertThat(accueilFenetre1.getCount()).isEqualTo(3L);
            assertThat(accueilFenetre1.getWindowEnd()).isEqualTo(5_000L);

            PageAnalytics produitsFenetre1 = dernierResultat(results, "Produits", 0L);
            assertThat(produitsFenetre1).isNotNull();
            assertThat(produitsFenetre1.getCount()).isEqualTo(1L);
            assertThat(produitsFenetre1.getWindowEnd()).isEqualTo(5_000L);

            // Fenetre [5000, 10000) : le compteur repart a 1 pour Accueil
            PageAnalytics accueilFenetre2 = dernierResultat(results, "Accueil", 5_000L);
            assertThat(accueilFenetre2).isNotNull();
            assertThat(accueilFenetre2.getCount()).isEqualTo(1L);
            assertThat(accueilFenetre2.getWindowEnd()).isEqualTo(10_000L);

            // Aucune autre fenetre n'a ete produite
            assertThat(results).allSatisfy(kv -> assertThat(kv.value.getWindowStart()).isIn(0L, 5_000L));
        }
    }

    private static PageAnalytics dernierResultat(List<KeyValue<String, PageAnalytics>> results,
                                                 String page, long windowStart) {
        PageAnalytics dernier = null;
        for (KeyValue<String, PageAnalytics> kv : results) {
            if (page.equals(kv.key) && kv.value.getWindowStart() == windowStart) {
                dernier = kv.value;
            }
        }
        return dernier;
    }
}
