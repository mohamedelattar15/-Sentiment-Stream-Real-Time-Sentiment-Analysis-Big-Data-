import os
import logging
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, udf, struct
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.ml import PipelineModel

# Configuration
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
INPUT_TOPIC = os.environ.get('INPUT_TOPIC', 'tweets-prets')
POSTGRES_URL = f"jdbc:postgresql://{os.environ.get('POSTGRES_HOST', 'postgres')}:5432/{os.environ.get('POSTGRES_DB', 'sentiment_db')}"
POSTGRES_PROPERTIES = {
    "user": os.environ.get('POSTGRES_USER', 'user'),
    "password": os.environ.get('POSTGRES_PASSWORD', 'password'),
    "driver": "org.postgresql.Driver"
}
MODEL_PATH = os.environ.get('MODEL_PATH', '/app/spark_model')

# Schéma des messages Kafka (Tweets pré-traités)
schema = StructType([
    StructField("tweet_id", IntegerType()),
    StructField("entity", StringType()),
    StructField("sentiment", StringType()),
    StructField("processed_tweet", StringType()),
    StructField("original_tweet", StringType())
])

def main():
    logger.info("🚀 Démarrage du Predictor Service (Spark Streaming)...")

    spark = SparkSession.builder \
        .appName("SentimentPredictorStreaming") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
        .config("spark.jars", "/app/postgresql-42.6.0.jar") \
        .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # Chargement du modèle Spark MLlib
    if not os.path.exists(MODEL_PATH):
        logger.error(f"❌ Modèle introuvable à {MODEL_PATH}. Veuillez entraîner le modèle d'abord.")
        # Optionnel: on pourrait déclencher l'entraînement ici comme avant
        return

    logger.info(f"📦 Chargement du modèle Spark MLlib depuis {MODEL_PATH}")
    model = PipelineModel.load(MODEL_PATH)

    # Lecture du flux Kafka
    logger.info(f"👂 Lecture du flux Kafka sur {INPUT_TOPIC}...")
    df_raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", INPUT_TOPIC) \
        .option("startingOffsets", "earliest") \
        .load()

    # Décodage JSON
    df_json = df_raw.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    # Prédiction avec le modèle
    df_predict = df_json.withColumnRenamed("processed_tweet", "text")
    
    predictions = model.transform(df_predict)

    # Extraction de la confiance (probabilité maximale)
    # Dans Spark MLlib, 'probability' est un vecteur [prob_classe_0, prob_classe_1, ...]
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql.functions import array_max
    
    predictions_with_conf = predictions.withColumn("probs", vector_to_array(col("probability"))) \
                                      .withColumn("confidence", array_max(col("probs")))

    # Nettoyage des résultats pour PostgreSQL
    final_output = predictions_with_conf.select(
        col("tweet_id"),
        col("original_tweet").alias("tweet_text"),
        col("predicted_label").alias("sentiment_predicted"),
        col("sentiment").alias("sentiment_real"),
        col("entity"),
        col("confidence")
    )

    # Écriture dans PostgreSQL via foreachBatch
    def write_to_postgres(batch_df, batch_id):
        if batch_df.count() > 0:
            logger.info(f"💾 Écriture du batch {batch_id} dans PostgreSQL ({batch_df.count()} lignes)")
            batch_df.write \
                .jdbc(url=POSTGRES_URL, table="tweets_analysis", mode="append", properties=POSTGRES_PROPERTIES)

    query = final_output.writeStream \
        .foreachBatch(write_to_postgres) \
        .start()

    logger.info("✅ Pipeline Spark Streaming actif !")
    query.awaitTermination()

if __name__ == "__main__":
    main()