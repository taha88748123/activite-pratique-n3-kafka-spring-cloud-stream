package ma.enset.sd.kafkaanalytics.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Resultat agrege produit par Kafka Streams : nombre de vues d'une page
 * sur une fenetre temporelle (fenetre tumbling de 5 secondes).
 *
 * <p>Ce message JSON circule sur le topic Kafka {@code page-analytics} puis est
 * pousse au tableau de bord web via Server-Sent Events (SSE).</p>
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class PageAnalytics {

    /** Page concernee (cle de l'agregation). */
    private String page;

    /** Nombre d'evenements comptes dans la fenetre. */
    private long count;

    /** Debut de la fenetre (epoch millis, inclus). */
    private long windowStart;

    /** Fin de la fenetre (epoch millis, exclu). */
    private long windowEnd;

    /** Horodatage de calcul du resultat (epoch millis). */
    private long timestamp;
}
