import os
from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.feature import Tokenizer, StopWordsRemover, HashingTF, IDF
from pyspark.ml.classification import LogisticRegression
from pyspark.sql.functions import col

# On initialise la session Spark
spark = SparkSession.builder \
    .appName("SentimentAnalysisTraining") \
    .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED") \
    .getOrCreate()

# Chemins
BASE_DIR = "/app"
DATA_PATH = os.path.join(BASE_DIR, 'data', 'twitter_training.csv')
MODEL_PATH = os.path.join(BASE_DIR, 'spark_model')

print(f"📁 Chargement des données depuis: {DATA_PATH}")

# Chargement du CSV
# Format: [ID, Entity, Sentiment, Text]
df = spark.read.csv(DATA_PATH, header=False, inferSchema=True) \
    .toDF("id", "entity", "label_string", "text")

# Nettoyage
df = df.dropna(subset=["text"])

# On définit le StringIndexer
from pyspark.ml.feature import StringIndexer
indexer = StringIndexer(inputCol="label_string", outputCol="label")

# Pipeline MLlib
from pyspark.ml.feature import IndexToString

tokenizer = Tokenizer(inputCol="text", outputCol="words")
remover = StopWordsRemover(inputCol="words", outputCol="filtered")
hashingTF = HashingTF(inputCol="filtered", outputCol="rawFeatures", numFeatures=10000)
idf = IDF(inputCol="rawFeatures", outputCol="features")
lr = LogisticRegression(maxIter=10, regParam=0.1)

# Convertir la prédiction numérique en string
# Note: On 'fit' l'indexer sur tout le DF pour avoir tous les labels possibles dans le converter
indexer_model = indexer.fit(df)
converter = IndexToString(inputCol="prediction", outputCol="predicted_label", labels=indexer_model.labels)

pipeline = Pipeline(stages=[indexer_model, tokenizer, remover, hashingTF, idf, lr, converter])

# Train/Test Split
(train_df, test_df) = df.randomSplit([0.8, 0.2], seed=42)

print("🚀 Entraînement du modèle Spark MLlib...")
model = pipeline.fit(train_df)

# Evaluation
predictions = model.transform(test_df)
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
evaluator = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="accuracy")
accuracy = evaluator.evaluate(predictions)
print(f"✅ Accuracy: {accuracy * 100:.2f}%")

print(f"💾 Sauvegarde du modèle Spark dans: {MODEL_PATH}")
model.write().overwrite().save(MODEL_PATH)

print("✅ Modèle Spark MLlib sauvegardé avec succès!")
spark.stop()
