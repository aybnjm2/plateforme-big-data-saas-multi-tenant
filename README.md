# Plateforme Big Data pour un SaaS multi-tenant

Pipeline Big Data de bout en bout pour une plateforme SaaS de **12 entreprises clientes** (les *tenants*) : traitement batch avec Spark, streaming Kafka → Spark Structured Streaming, lac de données **Bronze / Silver / Gold** sur MinIO, et analyse de graphes d'accès avec **GraphFrames** et **GraphX**.

Projet réalisé dans le cadre du cours *Écosystème Big Data 2* (EMSI, 5ᵉ année).

---

## Sommaire

1. [Objectifs](#objectifs)
2. [Architecture](#architecture)
3. [Prérequis](#prérequis)
4. [Démarrage rapide](#démarrage-rapide)
5. [Structure du dépôt](#structure-du-dépôt)
6. [Données](#données)
7. [Déroulé des 6 parties](#déroulé-des-6-parties)
8. [Lancer le streaming](#lancer-le-streaming)
9. [Lancer l'analyse GraphX (Scala)](#lancer-lanalyse-graphx-scala)
10. [Résultats de référence](#résultats-de-référence)
11. [Dépannage](#dépannage)
12. [Limites et pistes d'amélioration](#limites-et-pistes-damélioration)
13. [Sécurité](#sécurité)

---

## Objectifs

| Partie | Thème | Ce qu'on démontre |
|---|---|---|
| 1 | Environnement | Cluster Spark, connecteurs Kafka et S3A, accès à MinIO |
| 2 | RDD | Dédoublonnage, agrégations par clé, lignée (*lineage*), cache |
| 3 | DataFrame et SQL | Schémas explicites, jointure *broadcast*, plans `explain`, UDF contre expressions natives, Parquet partitionné |
| 4 | Streaming | `readStream` Kafka, `from_json`, modes de sortie, watermark, écriture Bronze |
| 5 | Pipeline de production | Déduplication avec watermark, enrichissement, fenêtres, Silver Parquet, Gold Delta, reprise exactement-une-fois |
| 6 | Graphes | Motifs et degrés (GraphFrames), algorithmes (GraphX), isolation entre tenants, détection d'anomalies |

---

## Architecture

```
                         ┌──────────────────────────────────────────────┐
  producer.py ──────────►│  Kafka (topic « events », 3 partitions)      │
  (--mode kafka)         └───────────────┬──────────────────────────────┘
                                         │ readStream
  producer.py ──► events_history.jsonl   ▼
  (--mode file)       │        ┌───────────────────┐
                      │        │ Spark Structured  │
                      ▼        │    Streaming      │
              ┌──────────────┐ └────────┬──────────┘
              │  BRONZE      │◄─────────┤ events_raw (JSON brut)
              │  (brut)      │          ▼
              └──────┬───────┘   ┌──────────────┐        ┌──────────────────┐
                     │ batch     │  SILVER      │───────►│  GOLD            │
                     └──────────►│  (Parquet)   │ fenêtres│  (Delta Lake)   │
                                 └──────┬───────┘        └──────────────────┘
                                        │ export Parquet
                                        ▼
                              GraphFrames (PySpark)  +  GraphX (Scala)
                                        │
                                        ▼
                         gold/graph_analysis/  +  JSON pour le tableau de bord Next.js
```

### Services Docker

| Service | Image | Rôle | Accès depuis la machine hôte |
|---|---|---|---|
| `spark-master` | `pyspark-notebook:spark-3.5.3` | Master Spark | UI : <http://localhost:8080> (port 7077 pour les clients) |
| `spark-worker-1`, `spark-worker-2` | idem | 2 workers (2 cœurs, 2 Gio chacun) | UI : ports 8081 et 8082 |
| `jupyter` | idem | Driver Spark, notebooks | <http://localhost:8888/?token=lab>, UI de l'application : <http://localhost:4040> |
| `kafka` | `apache/kafka:3.9.0` (KRaft) | Broker Kafka | `localhost:29092` (listener externe) |
| `kafka-init` | `apache/kafka:3.9.0` | Crée les topics `events` et `orders` (3 partitions) | — |
| `minio` | miroir `dappros/minio` | Stockage S3 | API : `localhost:9000`, console : <http://localhost:9001> |
| `minio-init` | `amazon/aws-cli` | Crée le bucket `lake` | — |

Dans le réseau Docker, les services se joignent par leur nom : `kafka:9092`, `minio:9000`, `spark-master:7077`.

### Data lake (bucket `lake`)

| Couche | Chemin | Contenu |
|---|---|---|
| Bronze | `bronze/history/events_history.jsonl`, `bronze/ref/tenants.json` | Données sources brutes |
| Bronze | `bronze/events_raw/` | Flux Kafka brut (JSON), partie 4 |
| Silver | `silver/events_history/` | Parquet nettoyé, partitionné par `tenant_id` et `date` (partie 3) |
| Silver | `silver/events_clean/` | Flux dédoublonné et enrichi (partie 5) |
| Silver | `silver/graph/` | Sommets, arêtes et accès exportés en Parquet (partie 6) |
| Gold | `gold/kpi_tenant_10min/` | KPI par tenant et par fenêtre de 10 minutes (**Delta Lake**) |
| Gold | `gold/graph_analysis/` | Métriques de graphe et anomalies, séparées par tenant |
| — | `checkpoints/` | Checkpoints des requêtes de streaming |

---

## Prérequis

- **Docker Desktop** (ou Docker Engine + Compose v2).
- **8 Gio de RAM** disponibles pour Docker, de préférence plus : le cluster Spark réserve 4 Gio à lui seul.
- Accès Internet au premier lancement : Spark télécharge les paquets Maven (connecteur Kafka, `hadoop-aws`, Delta Lake, GraphFrames).
- *(Optionnel)* Python 3.8+ sur la machine hôte pour lancer `producer.py` hors Docker.

---

## Démarrage rapide

```bash
# 1. Démarrer toute l'infrastructure
docker compose up -d

# 2. Vérifier que tout tourne (kafka-init et minio-init se terminent après leur tâche)
docker compose ps

# 3. Ouvrir Jupyter
#    http://localhost:8888/?token=lab
```

Contrôles rapides :

- <http://localhost:8080> : le master doit afficher **2 workers vivants** et **4 cœurs**.
- <http://localhost:9001> : console MinIO (identifiants ci-dessous), le bucket `lake` doit exister.
- `docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic events` : liste les 3 partitions du topic.

Arrêt :

```bash
docker compose down        # arrête les conteneurs
docker compose down -v     # arrête ET supprime les volumes (efface le contenu du lac)
```

---

## Structure du dépôt

```
.
├── docker-compose.yml          # infrastructure complète
├── README.md
├── Compte Rendu partie1-2-3e.pdf
├── all.py                      # export Python concaténé des notebooks (généré)
├── graph/                      # graphe utilisateurs–rôles–ressources (JSON Lines)
│   ├── users.json
│   ├── roles.json
│   ├── resources.json
│   ├── has_role.json
│   └── can_access.json
└── work/                       # monté dans Jupyter et les workers : /home/jovyan/work
    ├── producer.py             # générateur d'événements (modes file, kafka, graph)
    ├── tenants.json            # référentiel des 12 tenants (JSON Lines)
    ├── events_history.jsonl    # historique simulé (modes file)
    ├── partie1.ipynb … partie5.ipynb
    ├── partie6.ipynb           # graphes (GraphFrames)
    └── graphx_analysis.scala   # analyse GraphX, lancée avec spark-shell
```

> Seul le dossier `work/` est monté dans les conteneurs. Pour la partie 6, le notebook génère le graphe dans `work/graph/` avec `producer.py --mode graph`, ou tu y copies le dossier `graph/`.

---

## Données

### Générateur `producer.py`

```bash
# Historique : 7 jours simulés à partir du 09/11/2026
python producer.py --mode file --n 50000              # → events_history.jsonl

# Flux temps réel dans le topic Kafka « events »
python producer.py --mode kafka --rate 20 --bootstrap localhost:29092
python producer.py --mode kafka --rate 20 --dry-run   # test sans Kafka

# Graphe de la partie 6
python producer.py --mode graph --outdir graph
```

- Le mode Kafka demande `pip install kafka-python`.
- La clé des messages Kafka est `tenant_id`.
- Avec la même graine (`--seed`, 42 par défaut), les trois modes partagent les mêmes tenants, utilisateurs, rôles et ressources.
- Depuis un conteneur Docker, utilise `--bootstrap kafka:9092`. Depuis ta machine, `localhost:29092`.

### Événements (`events`)

```json
{
  "event_id": "EVT-000000123", "tenant_id": "T-03", "user_id": "U-03-0042",
  "session_id": "SES-00000456", "event_type": "RESOURCE_READ", "resource_id": "RS-03-0107",
  "endpoint": "/api/documents/[id]", "method": "GET", "status": "OK", "http_status": 200,
  "latency_ms": 134, "client": "web", "event_time": "2026-11-15T12:34:56Z"
}
```

| Champ | Valeurs |
|---|---|
| `event_type` | LOGIN, LOGOUT, PAGE_VIEW, RESOURCE_READ, RESOURCE_WRITE, RESOURCE_DELETE, EXPORT, API_CALL |
| `status` | `OK`, `ERROR` (erreur applicative 4xx/5xx), `DENIED` (401 connexion refusée, 403 accès non autorisé) |
| `resource_id` | `null` pour LOGIN, LOGOUT et PAGE_VIEW |
| `client` | web, mobile, api |

Le générateur simule volontairement des cas réels :

- environ **2 % de doublons** (même `event_id`) ;
- environ **5 % d'événements en retard**, jusqu'à 15 minutes ;
- quelques événements qui référencent une **ressource supprimée** ;
- des **anomalies de sécurité** cachées dans le graphe et dans les accès.

### Référentiel `tenants.json`

`tenant_id`, `name`, `sector`, `plan` (free, starter, pro, enterprise), `city`, `seats`, `created_at`.

### Graphe `graph/`

| Fichier | Type | Attributs principaux |
|---|---|---|
| `users.json` | sommet `user` | `department`, `is_service_account`, `status` (active, disabled) |
| `roles.json` | sommet `role` | `name`, `privilege_level` (1 à 4) |
| `resources.json` | sommet `resource` | `resource_type`, `sensitivity` (public, internal, confidential, restricted) |
| `has_role.json` | arête `HAS_ROLE` (user → role) | `granted_at` |
| `can_access.json` | arête `CAN_ACCESS` (role → resource) | `permission` (read, write, admin) |

Les identifiants sont **uniques sur toute la plateforme** (`U-03-0042`, `RL-03-ADMIN`, `RS-03-0107`). Les noms de rôles (« admin », « viewer ») se répètent d'un tenant à l'autre et ne doivent jamais servir d'identifiant.

---

## Déroulé des 6 parties

Les notebooks s'exécutent dans l'ordre. Chacun démarre sa propre session Spark (et arrête la précédente).

| Notebook | Contenu | Résultats produits |
|---|---|---|
| `partie1.ipynb` | Session Spark, connecteurs, test des executors | Master, version, cœurs disponibles |
| `partie2.ipynb` | RDD : dédoublonnage, événements OK, volume et latence par tenant, taux d'erreur, top 5 ressources, lignée | Tableaux par tenant, `toDebugString()` |
| `partie3.ipynb` | DataFrame, SQL, RDD comparés ; jointure avec `tenants` ; UDF contre `when/otherwise` ; `explain(True)` ; Parquet partitionné | `silver/events_history/`, tableau des temps |
| `partie4.ipynb` | Streaming Kafka : console `append` et `complete`, écriture Bronze, watermark de 10 min | `bronze/events_raw/`, logs de micro-batchs |
| `partie5.ipynb` | Pipeline en deux étages : dédup + enrichissement → Silver, fenêtres → Gold Delta, arrêt et reprise | `silver/events_clean/`, `gold/kpi_tenant_10min/` |
| `partie6.ipynb` + `graphx_analysis.scala` | Graphe : motifs, degrés, composantes, PageRank, isolation, anomalies | `gold/graph_analysis/`, JSON du tableau de bord |

### Choix techniques notables

- **Schémas explicites** partout : pas d'inférence, types stables.
- **Jointure `broadcast`** avec `tenants` (12 lignes) : aucun shuffle sur les événements.
- **`spark.sql.shuffle.partitions = 4`** : égal au nombre de cœurs. En streaming, cette valeur est figée dans le checkpoint.
- **Watermark de 20 minutes** pour la déduplication, supérieur aux 15 minutes de retard maximal du générateur.
- **Deux étages en partie 5** : la déduplication et les fenêtres sont deux opérateurs à état, séparés par la couche Silver.
- **Gold en Delta** avec `MERGE` sur (`tenant_id`, `window_start`) : le sink est idempotent, donc rejouable sans doublon.
- **`ACCESSED` hors du graphe structurel** : les degrés mesurent les droits, pas l'usage.

---

## Lancer le streaming

1. Démarre le producteur, soit dans le notebook :

   ```python
   %pip install -q kafka-python
   import subprocess, sys
   producer = subprocess.Popen([sys.executable, "/home/jovyan/work/producer.py",
                                "--mode", "kafka", "--rate", "20", "--bootstrap", "kafka:9092"])
   ```

   soit depuis ta machine : `python work/producer.py --mode kafka --rate 20 --bootstrap localhost:29092`.

2. **Le sink console n'écrit pas dans le notebook** mais dans les logs du conteneur. Pour les captures :

   ```bash
   docker logs -f jupyter
   ```

3. Arrête toutes les requêtes avant de passer au notebook suivant (`for q in spark.streams.active: q.stop()`), puis le producteur (`producer.terminate()`).

### Vérifier la reprise après arrêt (partie 5)

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh     --bootstrap-server localhost:9092 --topic events
```

Spark ne valide pas ses offsets dans Kafka : ils sont dans le dossier `offsets/` du checkpoint (`lake/checkpoints/…`). Il est donc normal que `--list` n'affiche aucun groupe.

---

## Lancer l'analyse GraphX (Scala)

Le notebook de la partie 6 exporte d'abord les tables en Parquet (`silver/graph/`) et écrit le script `work/graphx_analysis.scala`. Ensuite, dans un terminal de ta machine :

```bash
docker exec -it jupyter /usr/local/spark/bin/spark-shell \
  --master spark://spark-master:7077 \
  --total-executor-cores 2 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.driver.host=jupyter --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  -i /home/jovyan/work/graphx_analysis.scala
```

`--total-executor-cores 2` laisse 2 cœurs au notebook (qui en utilise 2 également) : sans cette limite, les deux applications se bloquent mutuellement.

### Versions compatibles

| Composant | Version |
|---|---|
| Spark | 3.5.3 |
| Scala | 2.12 |
| GraphFrames | 0.9.2 (`io.graphframes:graphframes-spark3_2.12:0.9.2`) et `pip install graphframes-py==0.9.2` |
| Delta Lake | 3.2.0 (`io.delta:delta-spark_2.12:3.2.0`) |
| Connecteur Kafka | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` |
| Hadoop AWS | 3.3.4 |

---

## Résultats de référence

Exécution de référence sur le jeu fourni :

- **46 919** événements `OK` après déduplication, latence moyenne pondérée d'environ **158 ms**.
- Les 4 plus gros tenants (T-01, T-02, T-07, T-11) concentrent 65 % du trafic OK. Les tenants à faible volume ont une latence plus élevée (environ 196 à 203 ms contre 143 à 148 ms).
- Topic `events` : 3 partitions très déséquilibrées (19 638, 64 710 et 21 724 messages), la clé étant le tenant.
- Graphe : 1 441 utilisateurs, 102 rôles, 1 264 ressources, 1 921 arêtes `HAS_ROLE` et 4 714 arêtes `CAN_ACCESS`.
- Anomalies présentes dans le graphe : un utilisateur cumule 10 rôles, un rôle d'un autre tenant donne accès à 17 ressources de T-08, un rôle mal configuré de T-11 ouvre 2 ressources de T-02, 3 arêtes visent des ressources supprimées, 6 comptes désactivés conservent un rôle de niveau 4.

---

## Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| `Initial job has not accepted any resources` | Un autre notebook garde les 4 cœurs | Ferme les notebooks précédents (*Shut Down Kernel*) ou arrête l'application sur <http://localhost:8080> |
| Le sink console n'affiche rien dans le notebook | La sortie va dans les logs du conteneur | `docker logs -f jupyter` |
| Téléchargement Maven qui échoue au démarrage de la session | Pas d'accès Internet depuis le conteneur | Vérifier le réseau ; le premier démarrage prend 1 à 3 minutes |
| `Update output mode not supported for session window` | `session_window` n'accepte que `append` | Utiliser `outputMode("append")` avec un watermark court |
| Le producteur Kafka n'arrive pas à se connecter | Mauvais listener | Dans Docker : `kafka:9092` ; depuis l'hôte : `localhost:29092` |
| `dropDuplicatesWithinWatermark` introuvable | Version de Spark < 3.5 | Utiliser `dropDuplicates(["event_id", "event_ts"])` |
| Une requête de streaming échoue après modification du code | Le checkpoint ne correspond plus à la requête | Changer le nom du dossier de checkpoint, ou le supprimer dans la console MinIO |
| `Path does not exist` pour `tenants.json` ou l'historique | Fichiers Bronze non chargés | Les déposer dans `lake/bronze/ref/` et `lake/bronze/history/` (console MinIO) |

---

## Limites et pistes d'amélioration

- **Petits fichiers** : les écritures fréquentes (Bronze toutes les 10 s, Gold à chaque `MERGE`) produisent beaucoup de petits fichiers. En production : `OPTIMIZE` Delta et compaction.
- **Partitions Kafka déséquilibrées** : la clé de partitionnement est le tenant, dont les volumes sont inégaux.
- **Seuils d'alerte** : calibrés sur 7 jours de données simulées, à recalibrer sur un trafic réel.
- **Relations inter-tenant** : toutes jugées non autorisées faute de liste blanche.
- **Centralité** (degré, PageRank) : indicateur de structure, jamais une preuve de fraude.
- Pistes : alertes en temps réel depuis le flux, sink Kafka transactionnel, tableau de bord Next.js alimenté par les exports JSON de `gold/graph_analysis/`.

---

## Sécurité

Les identifiants présents dans le dépôt (`minioadmin` / `minioadmin123`, token Jupyter `lab`) servent **uniquement à un environnement de laboratoire local**. Ne jamais les réutiliser ni exposer ces ports hors de la machine.

---

## Auteur

[Prénom NOM] : EMSI, 5ᵉ année, *Écosystème Big Data 2*.
