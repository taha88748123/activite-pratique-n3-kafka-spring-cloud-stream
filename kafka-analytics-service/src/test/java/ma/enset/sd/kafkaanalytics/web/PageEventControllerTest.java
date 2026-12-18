package ma.enset.sd.kafkaanalytics.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import ma.enset.sd.kafkaanalytics.model.PageAnalytics;
import ma.enset.sd.kafkaanalytics.model.PageEvent;
import ma.enset.sd.kafkaanalytics.services.AnalyticsStore;
import ma.enset.sd.kafkaanalytics.services.PageEventStore;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Test slice MVC du {@link PageEventController} : aucun broker Kafka, aucun binder Spring Cloud Stream.
 * {@link StreamBridge} et les stores sont remplaces par des mocks Mockito ({@link MockitoBean}).
 */
@WebMvcTest(controllers = PageEventController.class)
class PageEventControllerTest {

    private static final String BINDING = "pageEvents-out-0";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private StreamBridge streamBridge;

    @MockitoBean
    private PageEventStore pageEventStore;

    @MockitoBean
    private AnalyticsStore analyticsStore;

    @Test
    void postPublishShouldSendEventOnStreamBridgeAndReturn201() throws Exception {
        when(streamBridge.send(eq(BINDING), any(PageEvent.class))).thenReturn(true);
        PageEvent body = PageEvent.builder().page("Accueil").userId("u1").build();

        mockMvc.perform(post("/api/pages/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(body)))
                .andExpect(status().isCreated())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id").isNotEmpty())
                .andExpect(jsonPath("$.page").value("Accueil"))
                .andExpect(jsonPath("$.userId").value("u1"))
                .andExpect(jsonPath("$.timestamp").isNumber());

        ArgumentCaptor<Object> payloadCaptor = ArgumentCaptor.forClass(Object.class);
        verify(streamBridge).send(eq(BINDING), payloadCaptor.capture());
        PageEvent envoye = (PageEvent) payloadCaptor.getValue();
        assertThat(envoye.getId()).isNotBlank();
        assertThat(envoye.getPage()).isEqualTo("Accueil");
        assertThat(envoye.getUserId()).isEqualTo("u1");
        assertThat(envoye.getTimestamp()).isPositive();
    }

    @Test
    void postPublishShouldCompleteMissingFieldsWithDefaults() throws Exception {
        when(streamBridge.send(eq(BINDING), any(PageEvent.class))).thenReturn(true);

        mockMvc.perform(post("/api/pages/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"page\":\"  Blog  \"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.page").value("Blog"))
                .andExpect(jsonPath("$.userId").value("anonyme"))
                .andExpect(jsonPath("$.id").isNotEmpty())
                .andExpect(jsonPath("$.timestamp").isNumber());
    }

    @Test
    void postPublishShouldRejectBlankPageWithoutSendingToKafka() throws Exception {
        mockMvc.perform(post("/api/pages/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"page\":\"   \",\"userId\":\"u1\"}"))
                .andExpect(status().isBadRequest());

        // Aucun envoi vers Kafka n'a ete effectue (le mock StreamBridge peut recevoir des appels de lifecycle au demarrage)
        verify(streamBridge, never()).send(anyString(), any());
    }

    @Test
    void postPublishShouldReturn503WhenStreamBridgeFails() throws Exception {
        when(streamBridge.send(eq(BINDING), any(PageEvent.class))).thenReturn(false);

        mockMvc.perform(post("/api/pages/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"page\":\"Produits\",\"userId\":\"u2\"}"))
                .andExpect(status().isServiceUnavailable());
    }

    @Test
    void getPublishShouldGenerateEventSendItAndReturn200() throws Exception {
        when(streamBridge.send(eq(BINDING), any(PageEvent.class))).thenReturn(true);

        mockMvc.perform(get("/api/pages/publish")
                        .param("page", "Produits")
                        .param("userId", "u2"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id").isNotEmpty())
                .andExpect(jsonPath("$.page").value("Produits"))
                .andExpect(jsonPath("$.userId").value("u2"))
                .andExpect(jsonPath("$.timestamp").isNumber());

        ArgumentCaptor<Object> payloadCaptor = ArgumentCaptor.forClass(Object.class);
        verify(streamBridge).send(eq(BINDING), payloadCaptor.capture());
        PageEvent envoye = (PageEvent) payloadCaptor.getValue();
        assertThat(envoye.getPage()).isEqualTo("Produits");
        assertThat(envoye.getUserId()).isEqualTo("u2");
        assertThat(envoye.getTimestamp()).isPositive();
    }

    @Test
    void getPublishShouldUseDefaultUserId() throws Exception {
        when(streamBridge.send(eq(BINDING), any(PageEvent.class))).thenReturn(true);

        mockMvc.perform(get("/api/pages/publish").param("page", "Accueil"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.userId").value("u1"));
    }

    @Test
    void getPublishShouldReturn503WhenStreamBridgeFails() throws Exception {
        when(streamBridge.send(eq(BINDING), any(PageEvent.class))).thenReturn(false);

        mockMvc.perform(get("/api/pages/publish").param("page", "Accueil").param("userId", "u1"))
                .andExpect(status().isServiceUnavailable());
    }

    @Test
    void getEventsShouldReturnLatestEventsStoredByConsumer() throws Exception {
        PageEvent recent = PageEvent.builder().id("2").page("Blog").userId("u2").timestamp(2000L).build();
        PageEvent ancien = PageEvent.builder().id("1").page("Accueil").userId("u1").timestamp(1000L).build();
        when(pageEventStore.getLatest(50)).thenReturn(List.of(recent, ancien));

        mockMvc.perform(get("/api/pages/events"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$", hasSize(2)))
                .andExpect(jsonPath("$[0].id").value("2"))
                .andExpect(jsonPath("$[0].page").value("Blog"))
                .andExpect(jsonPath("$[0].userId").value("u2"))
                .andExpect(jsonPath("$[1].id").value("1"))
                .andExpect(jsonPath("$[1].page").value("Accueil"));
    }

    @Test
    void getEventsShouldForwardLimitParameter() throws Exception {
        when(pageEventStore.getLatest(5)).thenReturn(List.of());

        mockMvc.perform(get("/api/pages/events").param("limit", "5"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(0)));

        verify(pageEventStore).getLatest(5);
    }

    @Test
    void getLatestAnalyticsShouldReturnLatestResultPerPage() throws Exception {
        PageAnalytics accueil = PageAnalytics.builder()
                .page("Accueil").count(4).windowStart(0).windowEnd(5000).timestamp(5100).build();
        PageAnalytics produits = PageAnalytics.builder()
                .page("Produits").count(2).windowStart(0).windowEnd(5000).timestamp(5200).build();
        when(analyticsStore.getLatest()).thenReturn(List.of(accueil, produits));

        mockMvc.perform(get("/api/analytics/latest"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$", hasSize(2)))
                .andExpect(jsonPath("$[0].page").value("Accueil"))
                .andExpect(jsonPath("$[0].count").value(4))
                .andExpect(jsonPath("$[0].windowStart").value(0))
                .andExpect(jsonPath("$[0].windowEnd").value(5000))
                .andExpect(jsonPath("$[1].page").value("Produits"))
                .andExpect(jsonPath("$[1].count").value(2));
    }

    @Test
    void getAnalyticsHistoryShouldForwardLimitAndReturnHistory() throws Exception {
        PageAnalytics resultat = PageAnalytics.builder()
                .page("Panier").count(7).windowStart(5000).windowEnd(10000).timestamp(10100).build();
        when(analyticsStore.getHistory(20)).thenReturn(List.of(resultat));

        mockMvc.perform(get("/api/analytics/history").param("limit", "20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].page").value("Panier"))
                .andExpect(jsonPath("$[0].count").value(7))
                .andExpect(jsonPath("$[0].windowStart").value(5000))
                .andExpect(jsonPath("$[0].windowEnd").value(10000));

        verify(analyticsStore).getHistory(20);
    }

    @Test
    void getAnalyticsStreamShouldReturnAnSseEmitterWithTextEventStreamContentType() throws Exception {
        // Emetteur SSE avec un evenement "snapshot" deja en buffer (comme le fait AnalyticsStore.subscribe())
        SseEmitter emitter = new SseEmitter(0L);
        emitter.send(SseEmitter.event().name("snapshot").data("{\"latest\":[],\"history\":[]}", MediaType.APPLICATION_JSON));
        when(analyticsStore.subscribe()).thenReturn(emitter);

        MvcResult result = mockMvc.perform(get("/api/analytics/stream")
                        .accept(MediaType.TEXT_EVENT_STREAM))
                .andExpect(request().asyncStarted())
                .andExpect(status().isOk())
                .andReturn();

        assertThat(result.getResponse().getContentType()).startsWith(MediaType.TEXT_EVENT_STREAM_VALUE);
        assertThat(result.getResponse().getContentAsString()).contains("event:snapshot");
        verify(analyticsStore).subscribe();
    }
}
