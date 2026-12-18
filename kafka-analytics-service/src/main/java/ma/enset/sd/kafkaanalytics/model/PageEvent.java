package ma.enset.sd.kafkaanalytics.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Evenement de navigation sur une page du site.
 *
 * <p>C'est le message JSON qui circule sur le topic Kafka {@code page-events}
 * (produit par le controller REST, le Supplier ou tout producteur externe).</p>
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class PageEvent {

    /** Identifiant unique de l'evenement (UUID). */
    private String id;

    /** Page consultee : Accueil, Produits, Contact, Panier, Blog... */
    private String page;

    /** Identifiant de l'utilisateur (ex. u1, u2...). */
    private String userId;

    /** Horodatage de l'evenement en millisecondes depuis l'epoque Unix. */
    private long timestamp;
}
