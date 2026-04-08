from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_csv, window, trim

# Initialisation de la session Spark
spark = SparkSession.builder.appName("AnalyseSessionsTempsReel").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

csv_schema = "user_id STRING, timestamp STRING, platform STRING, action STRING, session_id STRING, device STRING, country STRING, age_group STRING, lifestyle STRING, topic STRING, duration_sec STRING, sentiment STRING"

# Lecture du flux Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "social_media_events") \
    .option("startingOffsets", "latest") \
    .load()

# Formatage des données
parsed_df = df.selectExpr("CAST(value AS STRING) as csv_line") \
    .withColumn("data", from_csv(col("csv_line"), csv_schema)) \
    .select("data.*")

prepared_df = parsed_df \
    .withColumn("timestamp", trim(col("timestamp")).cast("timestamp"))

# Regroupement par fenêtre d'une minute et par session_id pour mesurer l'engagement
sessions_activity_df = prepared_df \
    .withWatermark("timestamp", "2 minutes") \
    .groupBy(
        window(col("timestamp"), "1 minute"),
        col("session_id")
    ) \
    .count()

# Aplatir le schéma pour la compatibilité CSV
flattened_df = sessions_activity_df \
    .withColumn("window_start", col("window.start")) \
    .withColumn("window_end", col("window.end")) \
    .drop("window")

# Écriture dans HDFS
query = flattened_df.coalesce(1).writeStream \
    .outputMode("append") \
    .format("csv") \
    .option("path", "hdfs://hdfs-namenode:9000/data/session_stream") \
    .option("checkpointLocation", "hdfs://hdfs-namenode:9000/checkpoints/session_stream") \
    .start()

query.awaitTermination()