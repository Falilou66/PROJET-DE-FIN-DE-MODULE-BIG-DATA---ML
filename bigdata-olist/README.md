# Projet Big Data — Prédiction des retards de livraison (Olist)

Kafka → Spark Structured Streaming (cluster Docker) → Parquet → S3 → PySpark sur EMR.

## Versions figées
| Composant | Version |
|---|---|
| Java | 17 (image `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu`) |
| Spark | 3.5.3 |
| Connecteur Kafka | `spark-sql-kafka-0-10_2.12:3.5.3` (jars pré-installés) |
| Kafka | 3.8.0 (KRaft, 1 broker) |
| XGBoost | 2.1.4 (`xgboost.spark`) |
| EMR (cible) | 7.x (Spark 3.5.x) — à confirmer avant le lancement |

## Arborescence
```
docker-compose.yml       Kafka, Spark Master, 2 Workers, Jupyter
docker/                  Dockerfile.spark + requirements.txt
producer/producer.py     Producteur Kafka (hôte)
work/streaming/          Job Structured Streaming
work/notebooks/          Notebook d'expérimentation (à venir)
work/emr/                Application PySpark autonome (à venir)
scripts/create_topic.sh  Création du topic
data/olist/              CSV Olist (non versionnés)
```

## Démarrage
```bash
# 0. Placer les CSV Olist (Kaggle) dans data/olist/
cp .env.example .env
docker compose up -d --build
docker compose ps

# 1. Topic (3 partitions, clé = order_id)
bash scripts/create_topic.sh orders.events 3

# 2. Job streaming (dans Jupyter)
docker exec -it jupyter spark-submit --master spark://spark-master:7077 \
  --total-executor-cores 2 /work/streaming/stream_orders.py

# 3. Producteur (hôte) — autre terminal
pip install confluent-kafka pandas
python producer/producer.py --data-dir data/olist --limit 5000 --rate 200 --dup-rate 0.02 --invalid-rate 0.01
```

## Interfaces (preuves à capturer)
- Spark Master : http://localhost:8080 (2 workers ALIVE)
- Workers : http://localhost:8081 / 8082
- Application driver : http://localhost:4040
- Jupyter : http://localhost:8888 (token dans `.env`)

## Vérifications Kafka
```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic orders.events --from-beginning --max-messages 3
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic orders.events
```

## Test de reprise
1. Lancer le job, publier 2000 événements, vérifier `data/stream/valid`.
2. Arrêter le job (Ctrl-C), publier 2000 autres événements.
3. Relancer **la même commande** : seuls les nouveaux offsets sont lus (checkpoint `data/checkpoints/`).
4. Vérifier : `count(distinct order_id) == count(*)` dans `data/stream/valid`.

## Arrêt / redémarrage
```bash
docker compose stop          # conserve volumes et données
docker compose up -d         # reprise
docker compose down -v       # ATTENTION : supprime le volume Kafka
```

## AWS (ne jamais committer de clés)
Utiliser `aws configure` / profils / rôles IAM EMR. Aucune clé dans le dépôt ni le rapport.
