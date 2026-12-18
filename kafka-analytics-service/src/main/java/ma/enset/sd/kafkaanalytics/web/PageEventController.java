package ma.enset.sd.kafkaanalytics.web;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import ma.enset.sd.kafkaanalytics.model.PageAnalytics;
import ma.enset.sd.kafkaanalytics.model.PageEvent;
import ma.enset.sd.kafkaanalytics.services.AnalyticsStore;
import ma.enset.sd.kafkaanalytics.services.PageEventStore;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;
import java.util.UUID;

/**
 * API REST de l'application :
 * <ul>
 *     <li><b>Producer</b> : {@code POST /api/pages/publish} et {@code GET /api/pages/publish}
 *         publient un {@link PageEvent} sur le topic Kafka {@code page-events} via {@link StreamBridge} ;</li>
 *     <li><b>Lecture</b> : derniers evenements recus par le consumer, derniers resultats analytics et historique ;</li>
 *     <li><b>Temps reel</b> : {@code GET /api/analytics/stream} expose un flux Server-Sent Events (SSE).</li>
 * </ul>
 */
@Slf4j
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
@Tag(name = "Pages & Analytics",
        description = "Publication d'evenements de navigation (Producer Kafka) et resultats du stream analytics temps reel")
public class PageEventController {

    /** Binding de sortie Spring Cloud Stream configure vers le topic Kafka {@code page-events}. */
    public static final String PAGE_EVENTS_OUT_BINDING = "pageEvents-out-0";

    private final StreamBridge streamBridge;
    private final PageEventStore pageEventStore;
    private final AnalyticsStore analyticsStore;

    /**
     * Publie un evenement de navigation fourni dans le corps de la requete.
     * Les champs manquants sont completes automatiquement (id UUID, userId "anonyme", timestamp courant).
     */
    @PostMapping(value = "/pages/publish",
            consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Publier un PageEvent (corps JSON)",
            description = "Envoie l'evenement sur le topic Kafka 'page-events' via StreamBridge.send(\"pageEvents-out-0\", event). "
                    + "Retourne 201 avec l'evenement publie, 400 si la page est vide, 503 si l'envoi echoue.")
    public ResponseEntity<PageEvent> publish(@RequestBody PageEvent event) {
        if (event == null || event.getPage() == null || event.getPage().isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        event.setPage(event.getPage().trim());
        if (event.getId() == null || event.getId().isBlank()) {
            event.setId(UUID.randomUUID().toString());
        }
        if (event.getUserId() == null || event.getUserId().isBlank()) {
            event.setUserId("anonyme");
        }
        if (event.getTimestamp() <= 0) {
            event.setTimestamp(System.currentTimeMillis());
        }
        return publier(event, HttpStatus.CREATED);
    }

    /**
     * Genere un evenement de navigation pour la page et l'utilisateur passes en parametres, puis le publie.
     */
    @GetMapping(value = "/pages/publish", produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Publier un PageEvent (parametres GET)",
            description = "Genere un PageEvent (id UUID, timestamp courant) puis l'envoie sur le topic Kafka 'page-events' via StreamBridge. "
                    + "Retourne 200 avec l'evenement publie.")
    public ResponseEntity<PageEvent> publishGet(
            @RequestParam(name = "page")
            @Parameter(description = "Nom de la page consultee", example = "Accueil") String page,
            @RequestParam(name = "userId", defaultValue = "u1")
            @Parameter(description = "Identifiant de l'utilisateur", example = "u1") String userId) {
        if (page == null || page.isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        PageEvent event = PageEvent.builder()
                .id(UUID.randomUUID().toString())
                .page(page.trim())
                .userId(userId == null || userId.isBlank() ? "anonyme" : userId.trim())
                .timestamp(System.currentTimeMillis())
                .build();
        return publier(event, HttpStatus.OK);
    }

    /** Derniers evenements recus par le consumer Kafka sur le topic {@code page-events}. */
    @GetMapping(value = "/pages/events", produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Derniers PageEvent recus par le consumer",
            description = "Retourne les derniers evenements stockes en memoire par pageEventsConsumer (du plus recent au plus ancien).")
    public List<PageEvent> events(
            @RequestParam(name = "limit", defaultValue = "50")
            @Parameter(description = "Nombre maximum d'evenements retournes") int limit) {
        return pageEventStore.getLatest(limit);
    }

    /** Dernier resultat analytics connu pour chaque page (une entree par page). */
    @GetMapping(value = "/analytics/latest", produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Derniers resultats analytics par page",
            description = "Retourne le dernier PageAnalytics recu pour chaque page (compteur sur la derniere fenetre de 5 secondes).")
    public List<PageAnalytics> latestAnalytics() {
        return analyticsStore.getLatest();
    }

    /** Historique des resultats analytics (du plus recent au plus ancien). */
    @GetMapping(value = "/analytics/history", produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Historique des resultats analytics",
            description = "Retourne les derniers PageAnalytics recus (du plus recent au plus ancien).")
    public List<PageAnalytics> analyticsHistory(
            @RequestParam(name = "limit", defaultValue = "100")
            @Parameter(description = "Nombre maximum de resultats retournes") int limit) {
        return analyticsStore.getHistory(limit);
    }

    /** Flux SSE temps reel : evenement "snapshot" a la connexion puis "analytics" a chaque resultat. */
    @GetMapping(value = "/analytics/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @Operation(summary = "Flux SSE des resultats analytics en temps reel",
            description = "Ouvre un flux Server-Sent Events. Envoie un evenement 'snapshot' (derniers resultats + historique) "
                    + "des la connexion, puis un evenement 'analytics' a chaque PageAnalytics produit par Kafka Streams.")
    public SseEmitter analyticsStream() {
        return analyticsStore.subscribe();
    }

    /** Envoi effectif sur Kafka via StreamBridge et gestion de l'echec. */
    private ResponseEntity<PageEvent> publier(PageEvent event, HttpStatus statutSucces) {
        boolean envoye = streamBridge.send(PAGE_EVENTS_OUT_BINDING, event);
        if (!envoye) {
            log.warn("Echec de publication de l'evenement {} vers le binding {}", event, PAGE_EVENTS_OUT_BINDING);
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
        }
        log.info("Evenement publie sur 'page-events' : id={} page={} userId={}",
                event.getId(), event.getPage(), event.getUserId());
        return ResponseEntity.status(statutSucces).body(event);
    }
}
