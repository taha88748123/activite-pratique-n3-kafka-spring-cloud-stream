# Activité Pratique N3 — Kafka, Spring Cloud Stream et Kafka Streams

**Architecture événementielle & Data Analytics temps réel** — ENSET, Systèmes Distribués.

Ce projet implémente une chaîne complète de traitement d'événements de navigation web :

1. **Infrastructure Kafka** locale (Zookeeper + Kafka broker), lancée soit manuellement, soit avec Docker Compose (`docker-compose.yml`).
2. **Application Spring Boot** `kafka-analytics-service` (port **8085**) qui réunit dans un même processus :
   - un **Producer REST** (`StreamBridge`) ;
   - un **Consumer** des événements bruts (`page-events`) ;
   - un **Supplier** d'événements aléatoires (1 par seconde) ;
   - un traitement **Data Analytics temps réel avec Kafka Streams** (comptage par page sur des fenêtres tumbling de **5 secondes**) ;
   - un **Consumer** des résultats analytics (`page-analytics`) ;
   - un **tableau de bord web** autonome (sans CDN) alimenté en temps réel par **Server-Sent Events (SSE)**.

---

## Sommaire

1. [Mapping consigne → réalisation](#1-mapping-consigne--réalisation)
2. [Architecture et flux de données](#2-architecture-et-flux-de-données)
3. [Structure du projet](#3-structure-du-projet)
4. [Prérequis et stack technique](#4-prérequis-et-stack-technique)
5. [Étape 1 — Kafka sans Docker (Zookeeper, Kafka server, console producer/consumer)](#5-étape-1--kafka-sans-docker-zookeeper-kafka-server-console-producerconsumer)
6. [Étape 2 — Kafka avec Docker (`docker-compose.yml`)](#6-étape-2--kafka-avec-docker-docker-composeyml)
7. [Étape 3 — Application Kafka + Spring Cloud Stream + Kafka Streams](#7-étape-3--application-kafka--spring-cloud-stream--kafka-streams)
8. [Endpoints REST, SSE et exemples `curl`](#8-endpoints-rest-sse-et-exemples-curl)
9. [Tableau de bord web temps réel](#9-tableau-de-bord-web-temps-réel)
10. [Tests](#10-tests)
11. [Arrêt des services et nettoyage](#11-arrêt-des-services-et-nettoyage)
12. [Limites et dépannage](#12-limites-et-dépannage)

---

## 1. Mapping consigne → réalisation

| Exigence de l'énoncé (`Activite_Pratique_N3.txt`) | Réalisation dans ce dossier |
|---|---|
| 1. Télécharger Kafka, démarrer Zookeeper, démarrer Kafka-server, tester avec `kafka-console-producer` / `kafka-console-consumer` | Procédure détaillée Windows/PowerShell en [§5](#5-étape-1--kafka-sans-docker-zookeeper-kafka-server-console-producerconsumer) |
| 2. Avec Docker : créer `docker-compose.yml`, démarrer `zookeeper` et `kafka-broker`, tester avec console producer/consumer | [`docker-compose.yml`](docker-compose.yml) (Confluent `cp-zookeeper:7.6.1` + `cp-kafka:7.6.1`, healthchecks) et [§6](#6-étape-2--kafka-avec-docker-docker-composeyml) |
| 3.a Un Service Producer Kafka via un Rest Controller | `web/PageEventController.java` : `POST /api/pages/publish` et `GET /api/pages/publish` → `StreamBridge.send("pageEvents-out-0", event)` |
| 3.b Un Service Consumer Kafka | `functions/PageEventFunctions.pageEventsConsumer()` (`Consumer<PageEvent>`, binding `pageEventsConsumer-in-0`, topic `page-events`, groupe `page-events-consumer-group`) + stockage `services/PageEventStore.java` |
| 3.c Un Service Supplier Kafka | `functions/PageEventFunctions.pageEventsSupplier()` (`Supplier<PageEvent>`, binding `pageEventsSupplier-out-0`, topic `page-events`, 1 événement aléatoire par seconde) |
| 3.d Un Service de Data Analytics Real Time Stream Processing avec Kafka Streams | `functions/PageEventFunctions.pageAnalytics()` (`Function<KStream<String, PageEvent>, KStream<String, PageAnalytics>>`, fenêtre tumbling de 5 s, comptage par page, sortie topic `page-analytics`) |
| 3.e Une application Web affichant les résultats du Stream Data Analytics en temps réel | `resources/static/index.html` : tableau de bord français, `EventSource` sur `/api/analytics/stream` (SSE) avec repli polling REST, barres par page, cartes, historique et formulaire de publication |
| Tests sans Kafka | 29 tests unitaires / slice MVC / `TopologyTestDriver` dans `src/test/java`, aucun broker ni binder démarré |

---

## 2. Architecture et flux de données

```text
                        ┌──────────────────────────────────────────────────────────────┐
                        │             kafka-analytics-service (port 8085)              │
                        │                                                              │
  Navigateur ──HTTP──►  │  PageEventController ── StreamBridge.send("pageEvents-out-0")│
  (index.html)          │           │                                                  │
      ▲                 │           ▼                                                  │
      │ SSE             │   ┌───────────────┐   pageEventsSupplier-out-0 (1 event/s)  │
      │ /api/analytics/ │   │   StreamBridge│───────────┐                              │
      │ stream          │   └───────┬───────┘           │                              │
      │                 │           │                   │                              │
      │                 │           ▼                   ▼                              │
      │                 │   ╔═══════════════════════════════════════════╗              │
      │                 │   ║        Topic Kafka : page-events          ║              │
      │                 │   ╚═══════╤═══════════════════════╤═══════════╝              │
      │                 │           │                       │                          │
      │                 │           ▼                       ▼                          │
      │                 │  pageEventsConsumer      pageAnalytics (Kafka Streams)       │
      │                 │  (Consumer<PageEvent>)   selectKey(page) → groupByKey         │
      │                 │           │              → windowedBy(5s, no grace)           │
      │                 │           ▼              → count() → toStream → map           │
      │                 │   PageEventStore                 │                            │
      │                 │   (50 derniers)                  ▼                            │
      │                 │                    ╔══════════════════════════════╗          │
      │                 │                    ║  Topic Kafka : page-analytics║          │
      │                 │                    ╚══════════════╤═══════════════╝          │
      │                 │                                   ▼                          │
      │                 │                    pageAnalyticsConsumer (Consumer<PageAnalytics>)
      │                 │                                   │                          │
      │                 │                                   ▼                          │
      └─────────────────┼───────────────────────────  AnalyticsStore ◄─────────────────┘
                        │                     (dernier résultat par page, historique,
                        │                      broadcast SseEmitter aux abonnés)
                        └──────────────────────────────────────────────────────────────┘
```

**Topics Kafka applicatifs** (créés automatiquement par les binders, `auto.create.topics.enable=true`) :

| Topic | Producteurs | Consommateurs | Contenu |
|---|---|---|---|
| `page-events` | `StreamBridge` (REST) + `pageEventsSupplier` | `pageEventsConsumer` (groupe `page-events-consumer-group`) + Kafka Streams (`pageAnalytics`) | `PageEvent` JSON : `{id, page, userId, timestamp}` |
| `page-analytics` | Kafka Streams (`pageAnalytics-out-0`) | `pageAnalyticsConsumer` (groupe `page-analytics-dashboard-group`) | `PageAnalytics` JSON : `{page, count, windowStart, windowEnd, timestamp}` |

**Bindings Spring Cloud Stream** (convention fonctionnelle `<beanName>-in-0` / `<beanName>-out-0`) :

| Fonction (`spring.cloud.function.definition`) | Type Java | Binding(s) | Destination | Groupe |
|---|---|---|---|---|
| `pageEventsConsumer` | `Consumer<PageEvent>` | `pageEventsConsumer-in-0` | `page-events` | `page-events-consumer-group` |
| `pageEventsSupplier` | `Supplier<PageEvent>` | `pageEventsSupplier-out-0` | `page-events` | — (poller 1000 ms) |
| *(StreamBridge)* | `StreamBridge.send("pageEvents-out-0", event)` | `pageEvents-out-0` | `page-events` | — |
| `pageAnalytics` | `Function<KStream<String, PageEvent>, KStream<String, PageAnalytics>>` | `pageAnalytics-in-0` / `pageAnalytics-out-0` | `page-events` → `page-analytics` | binder Kafka Streams (`kstream`) |
| `pageAnalyticsConsumer` | `Consumer<PageAnalytics>` | `pageAnalyticsConsumer-in-0` | `page-analytics` | `page-analytics-dashboard-group` |

---

## 3. Structure du projet

```text
Activite-Pratique-N3-Kafka-Spring-Cloud-Stream/
├── README.md                              # Ce fichier
├── docker-compose.yml                     # Zookeeper + Kafka broker (Confluent 7.6.1)
├── .gitignore
└── kafka-analytics-service/
    ├── pom.xml                            # Spring Boot 3.4.5 / Java 17 / Spring Cloud 2024.0.1
    └── src/
        ├── main/
        │   ├── java/ma/enset/sd/kafkaanalytics/
        │   │   ├── KafkaAnalyticsServiceApplication.java
        │   │   ├── config/
        │   │   │   └── KafkaSerdesConfig.java          # Beans Serde<PageEvent> et Serde<PageAnalytics>
        │   │   ├── functions/
        │   │   │   └── PageEventFunctions.java          # Consumer, Supplier, Function Kafka Streams, Consumer analytics
        │   │   ├── model/
        │   │   │   ├── PageEvent.java                   # id, page, userId, timestamp
        │   │   │   └── PageAnalytics.java               # page, count, windowStart, windowEnd, timestamp
        │   │   ├── services/
        │   │   │   ├── PageEventStore.java              # Stockage mémoire thread-safe (50 derniers PageEvent)
        │   │   │   └── AnalyticsStore.java              # Dernier résultat par page + historique + diffusion SSE
        │   │   └── web/
        │   │       └── PageEventController.java         # REST Producer + lecture + flux SSE + Swagger
        │   └── resources/
        │       ├── application.properties               # Fonctions, bindings, serdes, poller, ports
        │       └── static/
        │           └── index.html                       # Tableau de bord web temps réel (autonome, sans CDN)
        └── test/java/ma/enset/sd/kafkaanalytics/
            ├── functions/PageEventFunctionsTest.java    # Consumer, Supplier + topologie Kafka Streams (TopologyTestDriver)
            ├── services/AnalyticsStoreTest.java         # Stockage, historique borné, diffusion SSE (emitter de test)
            ├── services/PageEventStoreTest.java         # Capacité, ordre, thread-safety
            └── web/PageEventControllerTest.java         # @WebMvcTest + @MockitoBean StreamBridge (MockMvc)
```

---

## 4. Prérequis et stack technique

| Outil / dépendance | Version |
|---|---|
| Java (Temurin JDK) | **17** |
| Maven | 3.9+ |
| Docker + Docker Compose (optionnel, pour l'étape 2) | Docker Desktop / Compose v2 |
| Spring Boot | **3.4.5** |
| Spring Cloud | **2024.0.1** → Spring Cloud Stream **4.2.1** |
| `spring-kafka` | 3.3.5 (gérée par Boot) |
| `kafka-streams` / `kafka-clients` | 3.8.1 (gérée par Boot) |
| `springdoc-openapi-starter-webmvc-ui` | 2.8.6 |
| Lombok | gérée par Boot |

> ℹ️ En Spring Boot 3.4, le starter `spring-boot-starter-kafka` n'existe pas : le projet utilise donc directement `org.springframework.kafka:spring-kafka` et `org.apache.kafka:kafka-streams` (versions gérées par le parent Boot).

Ports utilisés : **8085** (application), **9092** (Kafka broker, accès hôte), **29092** (listener interne Docker), **2181** (Zookeeper).

---

## 5. Étape 1 — Kafka sans Docker (Zookeeper, Kafka server, console producer/consumer)

> ⚠️ Apache Kafka **4.x** fonctionne uniquement en mode KRaft (Zookeeper supprimé). Pour suivre l'énoncé (démarrage de Zookeeper puis du serveur Kafka), télécharger une distribution **Kafka 3.8.1** (même version que `kafka-clients`/`kafka-streams` du projet) : `kafka_2.13-3.8.1.tgz`.

1. Télécharger Kafka 3.8.1 depuis <https://kafka.apache.org/downloads> puis extraire l'archive dans un chemin court, par exemple `C:\kafka` (les scripts Windows supportent mal les chemins très longs).
2. Ouvrir **4 terminaux PowerShell** dans `C:\kafka` et lancer les commandes suivantes.

**Terminal 1 — Zookeeper :**

```powershell
cd C:\kafka
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

**Terminal 2 — Kafka server (broker) :**

```powershell
cd C:\kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

> Le fichier `config\server.properties` par défaut écoute sur `localhost:9092` (`listeners=PLAINTEXT://localhost:9092`) et se connecte à `zookeeper.connect=localhost:2181`. C'est exactement ce qu'attend l'application Spring Boot.

**Terminal 3 — Console consumer (lancer avant le producer) :**

```powershell
cd C:\kafka
.\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic test-topic --from-beginning
```

**Terminal 4 — Console producer :**

```powershell
cd C:\kafka
.\bin\windows\kafka-console-producer.bat --bootstrap-server localhost:9092 --topic test-topic
> bonjour kafka
> message 2
> message 3
```

Chaque ligne saisie dans le producer apparaît immédiatement dans le terminal du consumer. `--from-beginning` permet de relire les messages déjà publiés dans `test-topic`.

Commandes utiles :

```powershell
# Lister les topics
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --list

# Créer les topics de l'application (optionnel : Spring Cloud Stream les crée automatiquement)
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --if-not-exists --topic page-events --partitions 1 --replication-factor 1
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --if-not-exists --topic page-analytics --partitions 1 --replication-factor 1
```

Arrêt : `Ctrl+C` dans chaque terminal, ou `.\bin\windows\kafka-server-stop.bat` puis `.\bin\windows\zookeeper-server-stop.bat`.

---

## 6. Étape 2 — Kafka avec Docker (`docker-compose.yml`)

Le fichier [`docker-compose.yml`](docker-compose.yml) déclare :

- **`zookeeper`** (`confluentinc/cp-zookeeper:7.6.1`, port `2181`) avec healthcheck `cub zk-ready` ;
- **`kafka-broker`** (`confluentinc/cp-kafka:7.6.1`, port `9092:9092`) qui démarre une fois Zookeeper sain, avec :
  - `KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181`
  - `KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:29092,PLAINTEXT_HOST://0.0.0.0:9092`
  - `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka-broker:29092,PLAINTEXT_HOST://localhost:9092`
  - `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT`
  - `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1`, `KAFKA_BROKER_ID=1`
  - healthcheck `cub kafka-ready -b localhost:29092 1 30`.

### 6.1 Démarrer l'infrastructure

```powershell
cd "C:\Users\taha\Downloads\Systeme Decisionnel\Activite-Pratique-N3-Kafka-Spring-Cloud-Stream"
docker compose up -d
docker compose ps
```

Attendre que `zookeeper` et `kafka-broker` soient `healthy` (quelques secondes). Suivre les logs si besoin :

```powershell
docker compose logs -f kafka-broker
```

### 6.2 Tester avec le producer et le consumer console (via `docker exec`)

**Terminal 1 — consumer :**

```powershell
docker exec -it kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic test-topic --from-beginning
```

**Terminal 2 — producer :**

```powershell
docker exec -it kafka-broker kafka-console-producer --bootstrap-server localhost:9092 --topic test-topic
> hello docker kafka
> deuxième message
```

Les messages saisis apparaissent dans le terminal du consumer. `Ctrl+C` pour quitter chaque console.

> 💡 Depuis Git Bash / MSYS2, préfixer par `winpty` (ex. `winpty docker exec -it kafka-broker ...`) ou définir `MSYS_NO_PATHCONV=1`. Depuis PowerShell, `docker exec -it ...` fonctionne directement.

Autres commandes utiles dans le conteneur :

```powershell
# Lister les topics
docker exec -it kafka-broker kafka-topics --bootstrap-server localhost:9092 --list

# Créer les topics de l'application (optionnel)
docker exec -it kafka-broker kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic page-events --partitions 1 --replication-factor 1
docker exec -it kafka-broker kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic page-analytics --partitions 1 --replication-factor 1
```

L'application Spring Boot tourne sur l'hôte et se connecte à `localhost:9092` (listener `PLAINTEXT_HOST`). Un client exécuté dans un autre conteneur du même réseau Docker utiliserait `kafka-broker:29092`.

---

## 7. Étape 3 — Application Kafka + Spring Cloud Stream + Kafka Streams

### 7.1 Les services implémentés

| Service | Classe / méthode | Rôle |
|---|---|---|
| **Producer REST** | `PageEventController.publish` / `publishGet` → `StreamBridge.send("pageEvents-out-0", event)` | Publie un `PageEvent` sur `page-events` sans dépendre directement de l'API Kafka |
| **Consumer** | `PageEventFunctions.pageEventsConsumer()` | Reçoit chaque `PageEvent` de `page-events`, l'affiche dans les logs et l'ajoute à `PageEventStore` |
| **Supplier** | `PageEventFunctions.pageEventsSupplier()` | Génère un `PageEvent` aléatoire (page parmi `Accueil`, `Produits`, `Contact`, `Panier`, `Blog` ; utilisateur parmi `u1`…`u5`) toutes les secondes |
| **Data Analytics Kafka Streams** | `PageEventFunctions.pageAnalytics()` | Compte les événements par page dans des fenêtres de 5 secondes et publie des `PageAnalytics` sur `page-analytics` |
| **Consumer analytics + SSE** | `PageEventFunctions.pageAnalyticsConsumer()` → `AnalyticsStore.add(...)` | Stocke les résultats, garde le dernier par page + un historique borné (500), et diffuse chaque résultat aux abonnés `SseEmitter` |
| **Application web** | `static/index.html` + `GET /api/analytics/stream` | Dashboard français temps réel : barres par page, statistiques, historique, derniers événements, formulaire de publication |

### 7.2 Topologie Kafka Streams (fenêtre de 5 secondes)

```java
@Bean
public Function<KStream<String, PageEvent>, KStream<String, PageAnalytics>> pageAnalytics() {
    return input -> input
        .selectKey((key, event) -> event.getPage())                       // 1. la clé devient le nom de la page
        .groupByKey(Grouped.with(Serdes.String(), new JsonSerde<>(PageEvent.class))) // 2. regroupement par page
        .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5))) // 3. fenêtres tumbling de 5 s
        .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>as("page-analytics-store")
                .withKeySerde(Serdes.String())
                .withValueSerde(Serdes.Long()))                           // 4. comptage + state store
        .toStream()                                                       // 5. KStream<Windowed<String>, Long>
        .map((windowedKey, count) -> KeyValue.pair(
                windowedKey.key(),
                PageAnalytics.builder()
                        .page(windowedKey.key())
                        .count(count)
                        .windowStart(windowedKey.window().startTime().toEpochMilli())
                        .windowEnd(windowedKey.window().endTime().toEpochMilli())
                        .timestamp(System.currentTimeMillis())
                        .build()));                                       // 6. envoi vers page-analytics
}
```

Explications :

- **`selectKey`** : les événements arrivent avec des clés arbitraires (souvent `null` pour `StreamBridge`/`Supplier`) ; on re-clé par nom de page pour que toutes les vues d'une même page soient agrégées ensemble. Kafka Streams crée automatiquement un topic interne de repartitionnement.
- **`groupByKey`** : regroupe le flux par page avec les sérdes explicites `String` (clé) et `JsonSerde<PageEvent>` (valeur).
- **`windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))`** : fenêtres **tumbling** (fixes, non chevauchantes) de 5 secondes basées sur l'horodatage des enregistrements Kafka. `ofSizeWithNoGrace` signifie qu'aucune période de grâce n'est accordée : un événement arrivé après la fin de sa fenêtre est ignoré.
- **`count(...)`** : compte les événements par page et par fenêtre. Le résultat est matérialisé dans le state store local `page-analytics-store` (RocksDB) ; Kafka Streams crée aussi le topic interne de changelog associé.
- **`toStream().map(...)`** : chaque mise à jour du compteur devient un `PageAnalytics` (clé = page) publié sur le topic `page-analytics`. Le compteur est donc visible en direct : 1, 2, 3… à l'intérieur d'une même fenêtre, puis repart à 1 dans la fenêtre suivante.
- Exemple : 3 vues de `Accueil` entre t = 0 s et t = 4,999 s → `{page:"Accueil", count:3, windowStart:…0000, windowEnd:…5000}` ; une vue à t = 5 s → nouvelle fenêtre `[5000, 10000)` avec `count:1`.

**Sérdes** : `KafkaSerdesConfig` déclare deux beans `Serde<PageEvent>` et `Serde<PageAnalytics>` (`JsonSerde` typés). Le binder Kafka Streams 4.2 les sélectionne automatiquement pour le flux d'entrée (`pageAnalytics-in-0`) et le flux de sortie (`pageAnalytics-out-0`), ce qui évite toute désérialisation générique en `LinkedHashMap`. Les propriétés `default.key.serde` / `default.value.serde` et `spring.json.trusted.packages=*` demandées sont également configurées dans `application.properties`.

### 7.3 Configuration (`application.properties`)

```properties
spring.application.name=kafka-analytics-service
server.port=8085

spring.cloud.function.definition=pageEventsConsumer;pageEventsSupplier;pageAnalytics;pageAnalyticsConsumer

spring.kafka.bootstrap-servers=localhost:9092
spring.cloud.stream.kafka.binder.brokers=localhost:9092
spring.cloud.stream.kafka.streams.binder.brokers=localhost:9092

# Bindings
spring.cloud.stream.bindings.pageEventsConsumer-in-0.destination=page-events
spring.cloud.stream.bindings.pageEventsConsumer-in-0.group=page-events-consumer-group
spring.cloud.stream.bindings.pageEventsSupplier-out-0.destination=page-events
spring.cloud.stream.bindings.pageEventsSupplier-out-0.producer.poller.fixed-delay=1000
spring.cloud.stream.bindings.pageEventsSupplier-out-0.producer.poller.max-messages-per-poll=1
spring.cloud.stream.bindings.pageEvents-out-0.destination=page-events
spring.cloud.stream.bindings.pageAnalytics-in-0.destination=page-events
spring.cloud.stream.bindings.pageAnalytics-out-0.destination=page-analytics
spring.cloud.stream.bindings.pageAnalyticsConsumer-in-0.destination=page-analytics
spring.cloud.stream.bindings.pageAnalyticsConsumer-in-0.group=page-analytics-dashboard-group

# Poller global
spring.cloud.stream.poller.fixed-delay=1000
spring.cloud.stream.poller.max-messages-per-poll=1

# Kafka Streams
spring.cloud.stream.kafka.streams.binder.configuration.default.key.serde=org.apache.kafka.common.serialization.Serdes$StringSerde
spring.cloud.stream.kafka.streams.binder.configuration.default.value.serde=org.springframework.kafka.support.serializer.JsonSerde
spring.cloud.stream.kafka.streams.binder.configuration.spring.json.trusted.packages=*
spring.cloud.stream.kafka.streams.binder.configuration.commit.interval.ms=1000

# Binder Kafka classique
spring.cloud.stream.kafka.binder.configuration.spring.json.trusted.packages=*
spring.cloud.stream.kafka.binder.autoCreateTopics=true
```

(Le fichier complet est commenté dans `kafka-analytics-service/src/main/resources/application.properties`.)

### 7.4 Compiler et lancer l'application

Prérequis : le broker Kafka doit être démarré (§5 ou §6) et écouter sur `localhost:9092`.

```powershell
cd "C:\Users\taha\Downloads\Systeme Decisionnel\Activite-Pratique-N3-Kafka-Spring-Cloud-Stream\kafka-analytics-service"

# Compilation + tests + jar exécutable
mvn -B clean package

# Lancement du jar (port 8085)
java -jar target\kafka-analytics-service-1.0.0.jar

# ou en mode développement Maven
mvn spring-boot:run
```

Au démarrage, l'application :

1. crée/s'attache aux topics `page-events` et `page-analytics` ;
2. démarre le `Supplier` qui publie un `PageEvent` aléatoire **toutes les secondes** sur `page-events` ;
3. démarre le job Kafka Streams `pageAnalytics` (application id généré par le binder, topics internes de repartition et de changelog créés automatiquement) ;
4. alimente `AnalyticsStore` via `pageAnalyticsConsumer` et pousse les résultats aux navigateurs connectés en SSE.

### 7.5 Observer les topics dans les consoles Kafka

```powershell
# Événements bruts (REST + Supplier) au format JSON
docker exec -it kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic page-events --from-beginning

# Résultats agrégés produits par Kafka Streams
docker exec -it kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic page-analytics --from-beginning
```

Injecter un événement JSON brut dans `page-events` depuis la console producteur :

```powershell
# PowerShell : construire une ligne JSON avec le timestamp courant
$event = '{"id":"console-1","page":"Contact","userId":"u9","timestamp":' + [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() + '}'
$event | docker exec -i kafka-broker kafka-console-producer --bootstrap-server localhost:9092 --topic page-events
```

```bash
# Bash / Git Bash
echo "{\"id\":\"console-1\",\"page\":\"Contact\",\"userId\":\"u9\",\"timestamp\":$(date +%s000)}" \
  | docker exec -i kafka-broker kafka-console-producer --bootstrap-server localhost:9092 --topic page-events
```

L'événement est alors reçu par le consumer (`GET /api/pages/events`) et compté par Kafka Streams dans la fenêtre de 5 s en cours.

---

## 8. Endpoints REST, SSE et exemples `curl`

Base : `http://localhost:8085`. Documentation interactive : <http://localhost:8085/swagger-ui.html> (OpenAPI JSON : `/v3/api-docs`).

| Méthode | Endpoint | Description | Codes |
|---|---|---|---|
| `POST` | `/api/pages/publish` | Publie un `PageEvent` fourni dans le corps JSON (`StreamBridge.send("pageEvents-out-0", event)`). Complète `id` (UUID), `userId` (`anonyme`) et `timestamp` si absents. | `201` + événement publié, `400` si `page` vide, `503` si Kafka indisponible |
| `GET` | `/api/pages/publish?page=Accueil&userId=u1` | Génère un `PageEvent` (id UUID, timestamp courant) et le publie. `userId` vaut `u1` par défaut. | `200` + événement publié, `400`/`503` |
| `GET` | `/api/pages/events?limit=50` | Derniers `PageEvent` reçus par `pageEventsConsumer` (du plus récent au plus ancien, stockés en mémoire). | `200` |
| `GET` | `/api/analytics/latest` | Dernier `PageAnalytics` connu pour chaque page (tri par nom de page). | `200` |
| `GET` | `/api/analytics/history?limit=100` | Historique des résultats `PageAnalytics` (du plus récent au plus ancien, borné à 500). | `200` |
| `GET` | `/api/analytics/stream` | Flux **SSE** (`text/event-stream`) : événement `snapshot` à la connexion, puis événement `analytics` à chaque résultat Kafka Streams. | `200` |
| `GET` | `/` ou `/index.html` | Tableau de bord web temps réel. | `200` |

### 8.1 Exemples PowerShell (`curl.exe`)

```powershell
# Publier via GET
curl.exe "http://localhost:8085/api/pages/publish?page=Accueil&userId=u1"

# Publier via POST (corps JSON)
curl.exe -X POST http://localhost:8085/api/pages/publish `
  -H "Content-Type: application/json" `
  -d '{"id":"evt-001","page":"Produits","userId":"u2","timestamp":1730000000000}'

# Derniers événements reçus par le consumer
curl.exe "http://localhost:8085/api/pages/events?limit=10"

# Derniers résultats analytics par page
curl.exe http://localhost:8085/api/analytics/latest

# Historique des résultats analytics
curl.exe "http://localhost:8085/api/analytics/history?limit=20"

# Flux SSE (reste ouvert, Ctrl+C pour quitter) : affiche les événements snapshot puis analytics
curl.exe -N http://localhost:8085/api/analytics/stream
```

Équivalents `Invoke-RestMethod` :

```powershell
Invoke-RestMethod -Uri "http://localhost:8085/api/pages/publish?page=Blog&userId=u3"
Invoke-RestMethod -Method Post -Uri "http://localhost:8085/api/pages/publish" `
  -ContentType "application/json" -Body '{"page":"Panier","userId":"u4"}'
Invoke-RestMethod -Uri "http://localhost:8085/api/analytics/latest"
```

### 8.2 Exemples Bash / Git Bash

```bash
curl "http://localhost:8085/api/pages/publish?page=Accueil&userId=u1"

curl -X POST http://localhost:8085/api/pages/publish \
  -H "Content-Type: application/json" \
  -d '{"page":"Produits","userId":"u2"}'

curl "http://localhost:8085/api/pages/events?limit=10"
curl http://localhost:8085/api/analytics/latest
curl "http://localhost:8085/api/analytics/history?limit=20"
curl -N http://localhost:8085/api/analytics/stream
```

### 8.3 Format des événements SSE

À la connexion, le serveur envoie un événement `snapshot` :

```text
event:snapshot
data:{"latest":[{"page":"Accueil","count":3,"windowStart":1730000000000,"windowEnd":1730000005000,"timestamp":1730000004120}],"history":[...]}

```

Puis, à chaque `PageAnalytics` reçu du topic `page-analytics` :

```text
id:1
event:analytics
data:{"page":"Accueil","count":4,"windowStart":1730000000000,"windowEnd":1730000005000,"timestamp":1730000004980}

```

Le flux est maintenu ouvert (`SseEmitter` avec timeout `0`) ; les abonnés déconnectés sont retirés automatiquement (`onCompletion`, `onTimeout`, `onError`, erreur d'envoi).

---

## 9. Tableau de bord web temps réel

Ouvrir <http://localhost:8085/> (page `static/index.html`, 100 % autonome : CSS et JavaScript embarqués, **aucun CDN**).

Fonctionnalités :

- **Indicateur de connexion SSE** : vert « Connecté (SSE) », orange « reconnexion… », rouge « mode polling ».
- **Flux SSE** : `EventSource("/api/analytics/stream")` ; écoute des événements `snapshot` et `analytics`. En cas d'erreur/déconnexion, `EventSource` retente automatiquement et le dashboard bascule sur un **polling REST** de secours (`/api/analytics/latest` et `/api/analytics/history` toutes les 2 s) ; le polling s'arrête dès que le SSE est reconnecté.
- **Cartes** : total des vues sur la dernière fenêtre, pages actives, nombre d'événements en mémoire, heure de la dernière analyse.
- **Barres CSS par page** (`Accueil`, `Produits`, `Contact`, `Panier`, `Blog`) : compteur de la fenêtre de 5 s en cours, largeur proportionnelle au maximum, plage horaire de la fenêtre (`HH:MM:SS → HH:MM:SS`).
- **Formulaire de publication** : choix de la page + `userId` → `fetch POST /api/pages/publish` avec message de succès/erreur (400, 503, réseau).
- **Tableau « Derniers événements de navigation »** : alimenté par `GET /api/pages/events` toutes les 2 s.
- **Tableau « Historique des analyses »** : derniers `PageAnalytics` reçus par SSE (page, compteur, fenêtre, heure de calcul).

---

## 10. Tests

```powershell
cd "C:\Users\taha\Downloads\Systeme Decisionnel\Activite-Pratique-N3-Kafka-Spring-Cloud-Stream\kafka-analytics-service"
mvn -B -q test
```

**29 tests**, tous exécutés **sans Kafka, sans Zookeeper, sans Docker** et sans démarrer les binders Spring Cloud Stream :

| Classe de test | Nb | Ce qui est vérifié |
|---|---:|---|
| `services/PageEventStoreTest` | 5 | Ordre du plus récent au plus ancien, capacité bornée (éviction), limite demandée, `null`/`clear`, accès concurrents (8 threads × 200 ajouts) |
| `services/AnalyticsStoreTest` | 8 | Dernier résultat par page (fenêtre la plus récente, compteur max à fenêtre égale), tri par page, historique borné, entrées invalides ignorées, événement `snapshot` à l'abonnement, diffusion `analytics` (id, JSON), multi-abonnés, désabonnement si erreur d'envoi ou complétion (via un `SseEmitter` de test qui capture les événements) |
| `functions/PageEventFunctionsTest` | 4 | `pageEventsConsumer` alimente `PageEventStore` ; `pageAnalyticsConsumer` alimente `AnalyticsStore` ; `pageEventsSupplier` génère des événements valides (UUID, pages/utilisateurs attendus) ; **topologie Kafka Streams** validée en mémoire avec `TopologyTestDriver` : 3 vues `Accueil` + 1 `Produits` dans `[0, 5000)` → compteurs 3 et 1, puis nouvelle fenêtre `[5000, 10000)` → compteur 1 |
| `web/PageEventControllerTest` | 12 | `@WebMvcTest(PageEventController.class)` + `@MockitoBean StreamBridge`, `PageEventStore`, `AnalyticsStore` : POST/GET publish (`StreamBridge.send("pageEvents-out-0", …)`), valeurs par défaut, 400 page vide, 503 si envoi échoue, `/api/pages/events`, `/api/analytics/latest`, `/api/analytics/history`, flux SSE (`asyncStarted`, `Content-Type: text/event-stream`, événement `snapshot`) |

Build du jar sans tests :

```powershell
mvn -B -q -DskipTests package
# → target/kafka-analytics-service-1.0.0.jar
```

---

## 11. Arrêt des services et nettoyage

```powershell
# 1. Application Spring Boot : Ctrl+C dans le terminal (ou arreter le processus java)

# 2. Conteneurs Docker Kafka + Zookeeper
cd "C:\Users\taha\Downloads\Systeme Decisionnel\Activite-Pratique-N3-Kafka-Spring-Cloud-Stream"
docker compose down
# Pour supprimer aussi les topics/volumes ephemeres :
# docker compose down -v

# 3. Kafka local (etape 1) : Ctrl+C puis
C:\kafka\bin\windows\kafka-server-stop.bat
C:\kafka\bin\windows\zookeeper-server-stop.bat
```

En cas de redémarrage de l'application avec un broker existant, Kafka Streams reprend automatiquement son state store et ses offsets (application id généré par le binder).

---

## 12. Limites et dépannage

- **Docker non exécuté lors de la préparation** : le daemon Docker n'était pas démarré sur la machine de rédaction ; le `docker-compose.yml` et le `README` ont été rédigés/validés statiquement, seuls la compilation Maven, les tests et le packaging ont été exécutés.
- **Stores en mémoire** : `PageEventStore` (50 événements) et `AnalyticsStore` (dernier par page + historique de 500) sont locaux au processus. En cas de redémarrage ou de montée en charge multi-instances, il faudrait externaliser ces stores (Redis, base de données) ou interroger directement le state store Kafka Streams via `InteractiveQueryService`.
- **Dashboard multi-instances** : le SSE et les stores étant en mémoire, chaque instance ne pousse que les résultats qu'elle a consommés. En production, utiliser un groupe de consommateurs unique par tableau de bord ou un bus SSE partagé (par exemple Redis Pub/Sub ou Kafka).
- **Horodatage des fenêtres** : Kafka Streams fenêtre selon l'horodatage des enregistrements Kafka (event-time, fixé par le producteur au moment de l'envoi). Le champ `timestamp` du `PageEvent` est informatif ; avec `ofSizeWithNoGrace`, les événements arrivés après la fermeture de leur fenêtre sont ignorés (pas de période de grâce).
- **Volumétrie** : avec le `Supplier` (1 événement/s) et un cache désactivé côté compteur (chaque mise à jour est émise), le topic `page-analytics` reçoit autant de messages que d'événements. C'est voulu pour un affichage temps réel ; en production on pourrait augmenter `commit.interval.ms` / activer le cache ou n'émettre que les fenêtres closes (`suppress(untilWindowCloses(...))`).
- **`kafka-clients` / `kafka-streams` 3.8.1** : compatibles avec le broker Confluent 7.6.1 (Kafka 3.6) grâce à la rétrocompatibilité du protocole ; pour le Kafka local de l'étape 1, utiliser Kafka 3.8.1 (et non 4.x qui a supprimé Zookeeper).
- **Erreur `Mockito is unable to load ... MockMaker` / `Could not self-attach`** : problème d'attachement d'agent Byte Buddy sous Windows lorsque la mémoire ou l'espace disque de la machine est saturé ; libérer de la mémoire/disque puis relancer `mvn -B -q test`.
- **Kafka indisponible** : l'application démarre mais les bindings échouent tant que `localhost:9092` n'est pas joignable ; les endpoints REST de publication renvoient `503` si `StreamBridge.send` échoue. Démarrer le broker (§5 ou §6) avant de lancer l'application.
- **Choix de sérialisation** : si le broker contient déjà des messages `page-events` non conformes (JSON invalide), Kafka Streams peut journaliser une erreur de désérialisation ; purger les topics (`docker compose down -v` ou supprimer les topics) puis redémarrer.
