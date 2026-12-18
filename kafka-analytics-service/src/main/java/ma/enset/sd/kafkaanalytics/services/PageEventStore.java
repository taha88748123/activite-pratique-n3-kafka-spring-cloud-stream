package ma.enset.sd.kafkaanalytics.services;

import ma.enset.sd.kafkaanalytics.model.PageEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;

/**
 * Stockage en memoire, thread-safe, des N derniers {@link PageEvent} recus par le consumer Kafka.
 *
 * <p>Le nombre maximal d'evenements conserves est configurable via la propriete
 * {@code app.store.events-capacity} (50 par defaut). Les evenements sont restitues du plus recent
 * au plus ancien. Toutes les operations sont synchronisees afin d'eviter toute
 * {@link java.util.ConcurrentModificationException} entre le thread du consumer et les requetes HTTP.</p>
 */
@Component
public class PageEventStore {

    private final int capacity;
    private final Deque<PageEvent> events = new ArrayDeque<>();

    public PageEventStore(@Value("${app.store.events-capacity:50}") int capacity) {
        this.capacity = Math.max(1, capacity);
    }

    /**
     * Ajoute un evenement en tete de liste et supprime le plus ancien si la capacite est depassee.
     *
     * @param event evenement recu du topic {@code page-events} (ignore si {@code null})
     */
    public synchronized void add(PageEvent event) {
        if (event == null) {
            return;
        }
        events.addFirst(event);
        while (events.size() > capacity) {
            events.removeLast();
        }
    }

    /**
     * Retourne les {@code limit} evenements les plus recents (du plus recent au plus ancien).
     *
     * @param limit nombre maximum d'evenements souhaites (borne a la taille du store)
     * @return liste immutable (snapshot) des evenements
     */
    public synchronized List<PageEvent> getLatest(int limit) {
        int max = Math.max(0, Math.min(limit, events.size()));
        List<PageEvent> result = new ArrayList<>(max);
        Iterator<PageEvent> iterator = events.iterator();
        for (int i = 0; i < max && iterator.hasNext(); i++) {
            result.add(iterator.next());
        }
        return List.copyOf(result);
    }

    /**
     * Retourne tous les evenements presents dans le store (du plus recent au plus ancien).
     */
    public synchronized List<PageEvent> getLatest() {
        return getLatest(capacity);
    }

    /** Nombre d'evenements actuellement stockes. */
    public synchronized int size() {
        return events.size();
    }

    /** Capacite maximale du store. */
    public int getCapacity() {
        return capacity;
    }

    /** Vide le store (utile pour les tests ou une remise a zero manuelle). */
    public synchronized void clear() {
        events.clear();
    }
}
