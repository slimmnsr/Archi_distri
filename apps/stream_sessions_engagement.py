from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_csv, window, trim

# Initialisation de la session Spark
spark = SparkSession.builder.appName("AnalyseSessionsTempsReel").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema_csv = "user_id STRING, timestamp STRING, platform STRING, action STRING, session_id STRING, device STRING, country STRING, age_group STRING, lifestyle STRING, topic STRING, duration_sec STRING, sentiment STRING"

# Lecture du flux Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "social_media_events") \
    .option("startingOffsets", "latest") \
    .load()

# Formatage des données
df_analysé = df.selectExpr("CAST(value AS STRING) as csv_line") \
    .withColumn("data", from_csv(col("csv_line"), schema_csv)) \
    .select("data.*")

df_préparé = df_analysé \
    .withColumn("timestamp", trim(col("timestamp")).cast("timestamp"))

# Regroupement par fenêtre d'une minute et par session_id pour mesurer l'engagement
df_activité = df_préparé \
    .withWatermark("timestamp", "2 minutes") \
    .groupBy(
        window(col("timestamp"), "1 minute"),
        col("session_id")
    ) \
    .count()

# Aplatir le schéma
df_aplatie = df_activité \
    .withColumn("window_start", col("window.start")) \
    .withColumn("window_end", col("window.end")) \
    .drop("window")

# Ecriture dans HDFS
query = df_aplatie.coalesce(1).writeStream \
    .outputMode("append") \
    .format("csv") \
    .option("path", "hdfs://hdfs-namenode:9000/user/data/sessions_engagement_stream") \
    .option("checkpointLocation", "hdfs://hdfs-namenode:9000/user/data/checkpoints/sessions_engagement_stream") \
    .start()

query.awaitTermination()