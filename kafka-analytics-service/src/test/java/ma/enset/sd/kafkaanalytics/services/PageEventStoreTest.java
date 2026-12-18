package ma.enset.sd.kafkaanalytics.services;

import ma.enset.sd.kafkaanalytics.model.PageEvent;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests unitaires de {@link PageEventStore} : aucun contexte Spring, aucun Kafka.
 */
class PageEventStoreTest {

    private static PageEvent event(String id, String page) {
        return PageEvent.builder()
                .id(id)
                .page(page)
                .userId("u1")
                .timestamp(System.currentTimeMillis())
                .build();
    }

    @Test
    void shouldReturnEventsFromMostRecentToOldest() {
        PageEventStore store = new PageEventStore(10);
        PageEvent e1 = event("1", "Accueil");
        PageEvent e2 = event("2", "Produits");
        PageEvent e3 = event("3", "Blog");

        store.add(e1);
        store.add(e2);
        store.add(e3);

        assertThat(store.size()).isEqualTo(3);
        assertThat(store.getLatest()).containsExactly(e3, e2, e1);
    }

    @Test
    void shouldRespectCapacityAndEvictOldestEvents() {
        PageEventStore store = new PageEventStore(3);
        PageEvent e1 = event("1", "Accueil");
        PageEvent e2 = event("2", "Produits");
        PageEvent e3 = event("3", "Contact");
        PageEvent e4 = event("4", "Panier");
        PageEvent e5 = event("5", "Blog");

        store.add(e1);
        store.add(e2);
        store.add(e3);
        store.add(e4);
        store.add(e5);

        assertThat(store.getCapacity()).isEqualTo(3);
        assertThat(store.size()).isEqualTo(3);
        assertThat(store.getLatest()).containsExactly(e5, e4, e3);
    }

    @Test
    void shouldReturnAtMostRequestedNumberOfEvents() {
        PageEventStore store = new PageEventStore(10);
        store.add(event("1", "Accueil"));
        store.add(event("2", "Produits"));
        store.add(event("3", "Blog"));

        assertThat(store.getLatest(2)).extracting(PageEvent::getId).containsExactly("3", "2");
        assertThat(store.getLatest(0)).isEmpty();
        assertThat(store.getLatest(-5)).isEmpty();
        assertThat(store.getLatest(99)).hasSize(3);
    }

    @Test
    void shouldIgnoreNullEventsAndSupportClear() {
        PageEventStore store = new PageEventStore(5);
        store.add(null);
        assertThat(store.size()).isZero();

        store.add(event("1", "Accueil"));
        store.clear();
        assertThat(store.size()).isZero();
        assertThat(store.getLatest()).isEmpty();
    }

    @Test
    void shouldBeThreadSafeUnderConcurrentWrites() throws InterruptedException {
        int threads = 8;
        int eventsPerThread = 200;
        PageEventStore store = new PageEventStore(threads * eventsPerThread + 100);
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        for (int t = 0; t < threads; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < eventsPerThread; i++) {
                        store.add(event(threadId + "-" + i, "Accueil"));
                        store.getLatest(10);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        assertThat(done.await(15, TimeUnit.SECONDS)).isTrue();
        executor.shutdownNow();

        assertThat(store.size()).isEqualTo(threads * eventsPerThread);
        List<PageEvent> snapshot = new ArrayList<>(store.getLatest(threads * eventsPerThread));
        assertThat(snapshot).hasSize(threads * eventsPerThread);
    }
}
