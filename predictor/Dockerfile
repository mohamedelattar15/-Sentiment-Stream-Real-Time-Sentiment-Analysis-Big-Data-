# Utiliser une image Python basée sur Bullseye (plus stable pour Java 11)
FROM python:3.9-slim-bullseye

# Installer Java 11 (le plus compatible avec Spark 3.x)
RUN apt-get update && apt-get install -y \
    openjdk-11-jre-headless \
    gcc \
    libpq-dev \
    curl \
    procps \
    && rm -rf /var/lib/apt/lists/*

# Définir JAVA_HOME pour Bullseye
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

WORKDIR /app

# Dépendances Python
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Driver JDBC PostgreSQL
RUN curl -o /app/postgresql-42.6.0.jar https://jdbc.postgresql.org/download/postgresql-42.6.0.jar

# Scripts
COPY entrypoint.sh .
COPY predictor.py .
COPY train_spark_model.py .

RUN chmod +x entrypoint.sh

ENTRYPOINT ["./entrypoint.sh"]