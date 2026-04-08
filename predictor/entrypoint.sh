#!/bin/bash
set -e

echo "🔍 Vérification du modèle Spark..."
if [ ! -d "/app/spark_model" ] || [ ! -f "/app/spark_model/metadata/part-00000" ]; then
    echo "🔧 Modèle Spark MLlib introuvable ou incomplet. Lancement de l'entraînement..."
    python -u /app/train_spark_model.py
else
    echo "✅ Modèle Spark MLlib trouvé."
fi

echo "🚀 Lancement du Predictor Service..."
exec python -u /app/predictor.py
