from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Initialisation de la session Spark
spark = SparkSession.builder.appName("PreferencesParAge").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

DATA_DIR = "hdfs://hdfs-namenode:9000/user/data/" 
SRC_DATA_FILE = "social_media_events.csv"
AGE_GROUP_TOPIC_SUMMARY = "age_group_topic_summary"
AGE_GROUP_PLATFORM_SUMMARY = "age_group_platform_summary"

# Lecture et nettoyage des données CSV
df = spark.read.option("header", True).csv(DATA_DIR + SRC_DATA_FILE)
df_clean = df.dropna().drop_duplicates()

# 1. Préférences par thématique selon l'âge
agg_df_age_groups_topics = df_clean.groupBy("age_group") \
    .pivot("topic") \
    .count() \
    .fillna(0) \
    .sort("age_group")

print("Aperçu des préférences par thématique :")
agg_df_age_groups_topics.show()

try:
    agg_df_age_groups_topics.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(DATA_DIR + AGE_GROUP_TOPIC_SUMMARY)
except Exception as e:
    print(f"Erreur lors de la sauvegarde (thématiques) : {e}")

# 2. Préférences par plateforme selon l'âge
agg_df_age_groups_platforms = df_clean.groupBy("age_group") \
    .pivot("platform") \
    .count() \
    .fillna(0) \
    .sort("age_group")

print("Aperçu des préférences par plateforme :")
agg_df_age_groups_platforms.show()

try:
    agg_df_age_groups_platforms.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(DATA_DIR + AGE_GROUP_PLATFORM_SUMMARY)
except Exception as e:
    print(f"Erreur lors de la sauvegarde (plateformes) : {e}")

spark.stop()