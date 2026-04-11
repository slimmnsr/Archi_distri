# Projet : Principes fondamentaux des données massives et Architectures distribuées

Ce projet met en place une architecture Big Data avec **Docker**, combinant **HDFS**, **Spark** et **Kafka** pour du traitement de données distribué (Batch & Stream) sur un dataset de réseaux sociaux.

## 1. Démarrer l'infrastructure
A la racine du projet, lancez :
```bash
docker-compose up -d
```
Cela va démarrer les services suivants :
- **HDFS** : 1 NameNode, 2 DataNodes, 1 Secondary NameNode, et 1 client HDFS.
- **Spark** : 1 Master et 2 Workers.
- **Kafka & Zookeeper** : Pour la gestion des flux de données.
- **Data Generator** : Un service Python (`data-generator`) qui simule en continu l'envoi de données vers Kafka.

## 2. Préparation des données (Batch)

Avant de lancer les traitements Batch, il faut placer le fichier de données dans HDFS.
Le dossier `data/` local contenant le fichier `social_media_events.csv` est monté sur le conteneur `hdfs-client`.
Vous pouvez envoyer le fichier sur HDFS via les commandes suivantes :

```bash
docker exec -it hdfs-client bash -c "hdfs dfs -mkdir -p /user/data && hdfs dfs -put /data/social_media_events.csv /user/data/"
```

## 3. Lancer un traitement Batch (Spark)

Les scripts Spark situés dans le dossier local `apps/` sont montés dans le dossier `/opt/spark-apps` des conteneurs Spark.
Pour lancer l'analyse des tranches d'âges :

```bash
docker exec -it spark-master spark-submit /opt/spark-apps/batch_age_preferences.py
```

## 4. Lancer le traitement Stream (Kafka + Spark)

Le générateur de données (`data-generator`) démarrant automatiquement avec Docker Compose, le flux Kafka est déjà alimenté.

**Lancer le traitement de flux Spark**
Comme on utilise Kafka avec Spark, il faut injecter le package Spark-Kafka au lancement:

```bash
# Pour l'analyse de sentiment :
docker exec -it spark-master spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 /opt/spark-apps/stream_sentiment_topic.py

# Pour lister tout ce qu'il y a dans le dossier de résultats :
docker exec -it hdfs-client hdfs dfs -ls /user/data/sentiment_topic_stream/

# Pour afficher le contenu des fichiers CSV dans le terminal :
docker exec -it hdfs-client hdfs dfs -cat /user/data/sentiment_topic_stream/part-*.csv
# ou
docker exec -it hdfs-client hdfs dfs -cat /user/data/sentiment_topic_stream/part-00000-00ee919d-d1c5-461b-961b-682ebf98082e-c000.csv


# Ou pour l'analyse de l'engagement des sessions :
docker exec -it spark-master spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 /opt/spark-apps/stream_sessions_engagement.py

# Pour lister tout ce qu'il y a dans le dossier de résultats :
docker exec -it hdfs-client hdfs dfs -ls /user/data/sessions_engagement_stream/

# Pour afficher le contenu des fichiers CSV dans le terminal :
docker exec -it hdfs-client hdfs dfs -cat /user/data/sessions_engagement_stream/part-*.csv
```

Vous pouvez également vérifier les logs du générateur de données dans un autre terminal avec :

```bash
docker logs -f data-generator
```