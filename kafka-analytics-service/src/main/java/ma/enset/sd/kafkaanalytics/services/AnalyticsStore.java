package ma.enset.sd.kafkaanalytics.services;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import ma.enset.sd.kafkaanalytics.model.PageAnalytics;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Stockage en memoire des resultats analytics recus par le consumer {@code page-analytics}
 * et diffusion temps reel aux navigateurs abonnes via Server-Sent Events (SSE).
 *
 * <p>Responsabilites :</p>
 * <ul>
 *     <li>conserver le dernier resultat par page ({@link #getLatest()}) pour les cartes / barres du dashboard ;</li>
 *     <li>conserver un historique borne ({@link #getHistory(int)}) des resultats recus ;</li>
 *     <li>maintenir la liste des {@link SseEmitter} connectes et diffuser chaque nouveau resultat
 *         sous forme d'evenement SSE nomme {@code analytics} ;</li>
 *     <li>envoyer immediatement un evenement {@code snapshot} au nouvel abonne pour qu'il affiche
 *         l'etat courant sans attendre le prochain resultat Kafka Streams.</li>
 * </ul>
 */
@Slf4j
@Service
public class AnalyticsStore {

    /** Nom de l'evenement SSE envoye a chaque nouveau resultat analytics. */
    public static final String SSE_EVENT_ANALYTICS = "analytics";

    /** Nom de l'evenement SSE envoye a la connexion avec l'etat courant. */
    public static final String SSE_EVENT_SNAPSHOT = "snapshot";

    private final ObjectMapper objectMapper;
    private final int historyCapacity;

    /** Dernier resultat par page (une entree par page). */
    private final Map<String, PageAnalytics> latestByPage = new ConcurrentHashMap<>();

    /** Historique borne des resultats recus ; le plus recent en premier. */
    private final Deque<PageAnalytics> history = new ArrayDeque<>();

    /** Abonnes SSE actuellement connectes. */
    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    /** Compteur utilise comme identifiant des evenements SSE. */
    private final AtomicLong eventCounter = new AtomicLong();

    public AnalyticsStore(ObjectMapper objectMapper,
                          @Value("${app.analytics.history-capacity:500}") int historyCapacity) {
        this.objectMapper = objectMapper;
        this.historyCapacity = Math.max(1, historyCapacity);
    }

    /**
     * Enregistre un resultat analytics provenant du topic {@code page-analytics} :
     * mise a jour du dernier resultat de la page, ajout a l'historique et diffusion SSE.
     *
     * @param analytics resultat calcule par Kafka Streams (ignore si {@code null} ou sans page)
     */
    public void add(PageAnalytics analytics) {
        if (analytics == null || analytics.getPage() == null || analytics.getPage().isBlank()) {
            return;
        }
        synchronized (history) {
            history.addFirst(analytics);
            while (history.size() > historyCapacity) {
                history.removeLast();
            }
        }
        // On garde toujours le resultat de la fenetre la plus recente pour chaque page.
        latestByPage.merge(analytics.getPage(), analytics, AnalyticsStore::plusRecent);
        broadcast(SSE_EVENT_ANALYTICS, analytics);
    }

    /**
     * Retourne le dernier resultat connu pour chaque page (tri par nom de page).
     */
    public List<PageAnalytics> getLatest() {
        List<PageAnalytics> result = new ArrayList<>(latestByPage.values());
        result.sort(Comparator.comparing(PageAnalytics::getPage));
        return List.copyOf(result);
    }

    /**
     * Retourne l'historique complet (borne par la capacite configuree), du plus recent au plus ancien.
     */
    public List<PageAnalytics> getHistory() {
        return getHistory(historyCapacity);
    }

    /**
     * Retourne les {@code limit} derniers resultats analytics (du plus recent au plus ancien).
     */
    public List<PageAnalytics> getHistory(int limit) {
        synchronized (history) {
            int max = Math.max(0, Math.min(limit, history.size()));
            List<PageAnalytics> result = new ArrayList<>(max);
            Iterator<PageAnalytics> iterator = history.iterator();
            for (int i = 0; i < max && iterator.hasNext(); i++) {
                result.add(iterator.next());
            }
            return List.copyOf(result);
        }
    }

    /**
     * Ouvre un nouveau flux SSE pour un navigateur : enregistre l'emitter, branche les callbacks
     * de nettoyage (deconnexion / timeout / erreur) puis envoie immediatement un snapshot.
     *
     * @return emitter SSE a retourner par le controller ({@code produces = text/event-stream})
     */
    public SseEmitter subscribe() {
        SseEmitter emitter = createEmitter();
        emitters.add(emitter);

        Runnable cleanup = () -> emitters.remove(emitter);
        emitter.onCompletion(cleanup);
        emitter.onTimeout(() -> {
            cleanup.run();
            emitter.complete();
        });
        emitter.onError(error -> cleanup.run());

        sendSnapshot(emitter);
        return emitter;
    }

    /**
     * Fabrique de {@link SseEmitter} isolee dans une methode protegee afin de pouvoir
     * la remplacer dans les tests unitaires (aucun serveur HTTP necessaire).
     */
    protected SseEmitter createEmitter() {
        // Timeout 0 = pas d'expiration cote conteneur : la connexion reste ouverte jusqu'a deconnexion du client.
        return new SseEmitter(0L);
    }

    /** Nombre d'abonnes SSE actuellement connectes. */
    public int getSubscriberCount() {
        return emitters.size();
    }

    /** Retire un abonne (appele par les callbacks et en cas d'erreur d'envoi). */
    void removeSubscriber(SseEmitter emitter) {
        emitters.remove(emitter);
    }

    private void sendSnapshot(SseEmitter emitter) {
        try {
            Map<String, Object> snapshot = new LinkedHashMap<>();
            snapshot.put("latest", getLatest());
            snapshot.put("history", getHistory(50));
            String json = objectMapper.writeValueAsString(snapshot);
            emitter.send(SseEmitter.event()
                    .name(SSE_EVENT_SNAPSHOT)
                    .data(json, MediaType.APPLICATION_JSON));
        } catch (IOException | IllegalStateException e) {
            log.debug("Envoi du snapshot SSE impossible, abonne retire : {}", e.getMessage());
            emitters.remove(emitter);
        }
    }

    private void broadcast(String eventName, Object payload) {
        if (emitters.isEmpty()) {
            return;
        }
        final String json;
        try {
            json = objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            log.warn("Serialisation JSON impossible pour l'evenement SSE '{}' : {}", eventName, e.getMessage());
            return;
        }
        final long eventId = eventCounter.incrementAndGet();
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event()
                        .id(String.valueOf(eventId))
                        .name(eventName)
                        .data(json, MediaType.APPLICATION_JSON));
            } catch (IOException | IllegalStateException e) {
                // Client deconnecte ou emitter deja termine : on le retire silencieusement.
                log.debug("Abonne SSE deconnecte, suppression : {}", e.getMessage());
                emitters.remove(emitter);
                try {
                    emitter.completeWithError(e);
                } catch (Exception ignored) {
                    // rien a faire de plus
                }
            }
        }
    }

    /**
     * Conserve le resultat le plus pertinent entre l'ancien et le nouveau pour une meme page :
     * la fenetre la plus recente (windowEnd le plus grand), et a fenetre egale le compteur le plus eleve.
     */
    private static PageAnalytics plusRecent(PageAnalytics ancien, PageAnalytics nouveau) {
        if (nouveau.getWindowEnd() != ancien.getWindowEnd()) {
            return nouveau.getWindowEnd() > ancien.getWindowEnd() ? nouveau : ancien;
        }
        return nouveau.getCount() >= ancien.getCount() ? nouveau : ancien;
    }
}
