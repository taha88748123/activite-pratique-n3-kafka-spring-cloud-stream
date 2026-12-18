package ma.enset.sd.kafkaanalytics.services;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import ma.enset.sd.kafkaanalytics.model.PageAnalytics;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests unitaires de {@link AnalyticsStore} : stockage, historique borne et diffusion SSE
 * (via un emitter de test qui capture les evenements en memoire, sans serveur HTTP ni Kafka).
 */
class AnalyticsStoreTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private static PageAnalytics analytics(String page, long count, long windowStart, long windowEnd) {
        return PageAnalytics.builder()
                .page(page)
                .count(count)
                .windowStart(windowStart)
                .windowEnd(windowEnd)
                .timestamp(System.currentTimeMillis())
                .build();
    }

    /** Emitter de test : capture le texte des evenements SSE au lieu de les ecrire sur le reseau. */
    static class CapturingSseEmitter extends SseEmitter {

        final List<String> messages = new CopyOnWriteArrayList<>();
        volatile boolean failOnSend = false;

        CapturingSseEmitter() {
            super(0L);
        }

        @Override
        public void send(SseEventBuilder builder) throws IOException {
            if (failOnSend) {
                throw new IOException("Client deconnecte (simulation de test)");
            }
            StringBuilder sb = new StringBuilder();
            for (ResponseBodyEmitter.DataWithMediaType item : builder.build()) {
                sb.append(item.getData());
            }
            messages.add(sb.toString());
        }
    }

    /** Sous-classe de test qui remplace la fabrique d'emitters pour capturer les flux SSE. */
    static class TestableAnalyticsStore extends AnalyticsStore {

        final List<CapturingSseEmitter> created = new ArrayList<>();

        TestableAnalyticsStore(ObjectMapper objectMapper, int historyCapacity) {
            super(objectMapper, historyCapacity);
        }

        @Override
        protected SseEmitter createEmitter() {
            CapturingSseEmitter emitter = new CapturingSseEmitter();
            created.add(emitter);
            return emitter;
        }
    }

    /** Extrait et parse le JSON contenu dans le champ "data:" d'un message SSE. */
    private JsonNode extractData(String sseMessage) throws IOException {
        int index = sseMessage.indexOf("data:");
        assertThat(index).as("champ data: present dans le message SSE").isGreaterThanOrEqualTo(0);
        String json = sseMessage.substring(index + "data:".length()).trim();
        return objectMapper.readTree(json);
    }

    @Test
    void shouldKeepTheLatestResultPerPageAndSortByPage() {
        AnalyticsStore store = new AnalyticsStore(objectMapper, 100);

        store.add(analytics("Produits", 1, 0, 5000));
        store.add(analytics("Accueil", 2, 0, 5000));
        // Mise a jour du compteur dans la meme fenetre -> on garde le compteur le plus eleve
        store.add(analytics("Accueil", 3, 0, 5000));
        // Nouvelle fenetre pour Accueil -> elle devient le dernier resultat de la page
        store.add(analytics("Accueil", 1, 5000, 10000));
        // Resultat plus ancien recu en retard -> il ne doit pas ecraser la derniere fenetre
        store.add(analytics("Accueil", 9, 0, 5000));

        List<PageAnalytics> latest = store.getLatest();
        assertThat(latest).extracting(PageAnalytics::getPage).containsExactly("Accueil", "Produits");
        assertThat(latest.get(0).getCount()).isEqualTo(1);
        assertThat(latest.get(0).getWindowStart()).isEqualTo(5000);
        assertThat(latest.get(0).getWindowEnd()).isEqualTo(10000);
        assertThat(latest.get(1).getCount()).isEqualTo(1);
    }

    @Test
    void shouldKeepHighestCountForSameWindow() {
        AnalyticsStore store = new AnalyticsStore(objectMapper, 100);

        store.add(analytics("Blog", 4, 10000, 15000));
        store.add(analytics("Blog", 2, 10000, 15000));

        assertThat(store.getLatest()).hasSize(1);
        assertThat(store.getLatest().get(0).getCount()).isEqualTo(4);
    }

    @Test
    void shouldMaintainBoundedHistoryFromMostRecentToOldest() {
        AnalyticsStore store = new AnalyticsStore(objectMapper, 3);

        store.add(analytics("Accueil", 1, 0, 5000));
        store.add(analytics("Accueil", 2, 0, 5000));
        store.add(analytics("Produits", 1, 0, 5000));
        store.add(analytics("Blog", 1, 5000, 10000));
        store.add(analytics("Contact", 5, 5000, 10000));

        List<PageAnalytics> history = store.getHistory();
        assertThat(history).hasSize(3);
        assertThat(history).extracting(PageAnalytics::getPage).containsExactly("Contact", "Blog", "Produits");

        assertThat(store.getHistory(2)).extracting(PageAnalytics::getPage).containsExactly("Contact", "Blog");
        assertThat(store.getHistory(0)).isEmpty();
        assertThat(store.getHistory(-1)).isEmpty();
        assertThat(store.getHistory(99)).hasSize(3);
    }

    @Test
    void shouldIgnoreNullAndInvalidAnalytics() {
        AnalyticsStore store = new AnalyticsStore(objectMapper, 10);

        store.add(null);
        store.add(analytics(null, 1, 0, 5000));
        store.add(analytics("   ", 1, 0, 5000));

        assertThat(store.getLatest()).isEmpty();
        assertThat(store.getHistory()).isEmpty();
    }

    @Test
    void shouldSendSnapshotOnSubscribeThenBroadcastEachAnalyticsEvent() throws IOException {
        TestableAnalyticsStore store = new TestableAnalyticsStore(objectMapper, 10);
        store.add(analytics("Accueil", 2, 0, 5000));

        SseEmitter emitter = store.subscribe();
        assertThat(emitter).isNotNull();
        assertThat(store.getSubscriberCount()).isEqualTo(1);
        assertThat(store.created).hasSize(1);

        CapturingSseEmitter capture = store.created.get(0);
        assertThat(capture.messages).hasSize(1);
        String snapshotMessage = capture.messages.get(0);
        assertThat(snapshotMessage).contains("event:snapshot");
        JsonNode snapshot = extractData(snapshotMessage);
        assertThat(snapshot.get("latest")).hasSize(1);
        assertThat(snapshot.get("latest").get(0).get("page").asText()).isEqualTo("Accueil");
        assertThat(snapshot.get("latest").get(0).get("count").asLong()).isEqualTo(2);
        assertThat(snapshot.get("history")).hasSize(1);

        store.add(analytics("Accueil", 3, 0, 5000));

        assertThat(capture.messages).hasSize(2);
        String analyticsMessage = capture.messages.get(1);
        assertThat(analyticsMessage).contains("event:analytics");
        assertThat(analyticsMessage).contains("id:1");
        JsonNode data = extractData(analyticsMessage);
        assertThat(data.get("page").asText()).isEqualTo("Accueil");
        assertThat(data.get("count").asLong()).isEqualTo(3);
        assertThat(data.get("windowStart").asLong()).isZero();
        assertThat(data.get("windowEnd").asLong()).isEqualTo(5000);
        assertThat(data.get("timestamp").asLong()).isPositive();
    }

    @Test
    void shouldBroadcastToAllSubscribers() {
        TestableAnalyticsStore store = new TestableAnalyticsStore(objectMapper, 10);
        store.subscribe();
        store.subscribe();
        assertThat(store.getSubscriberCount()).isEqualTo(2);

        store.add(analytics("Panier", 1, 0, 5000));

        // Chaque abonne a recu le snapshot + l'evenement analytics
        assertThat(store.created.get(0).messages).hasSize(2);
        assertThat(store.created.get(1).messages).hasSize(2);
        assertThat(store.created.get(0).messages.get(1)).contains("event:analytics");
        assertThat(store.created.get(1).messages.get(1)).contains("event:analytics");
    }

    @Test
    void shouldRemoveSubscriberWhenSendFails() {
        TestableAnalyticsStore store = new TestableAnalyticsStore(objectMapper, 10);
        store.subscribe();
        assertThat(store.getSubscriberCount()).isEqualTo(1);

        store.created.get(0).failOnSend = true;
        store.add(analytics("Accueil", 1, 0, 5000));

        assertThat(store.getSubscriberCount()).isZero();
        // Le resultat est tout de meme stocke malgre l'echec de diffusion
        assertThat(store.getLatest()).hasSize(1);
    }

    @Test
    void shouldUnregisterSubscriberOnCompletion() {
        TestableAnalyticsStore store = new TestableAnalyticsStore(objectMapper, 10);
        store.subscribe();
        store.subscribe();
        assertThat(store.getSubscriberCount()).isEqualTo(2);

        // Simule le callback onCompletion / onError du conteneur
        store.removeSubscriber(store.created.get(0));
        assertThat(store.getSubscriberCount()).isEqualTo(1);

        store.add(analytics("Accueil", 1, 0, 5000));
        assertThat(store.created.get(0).messages).hasSize(1);
        assertThat(store.created.get(1).messages).hasSize(2);
    }
}
