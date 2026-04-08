# Utiliser une image Python slim (NLTK uniquement, pas de Spark)
FROM python:3.9-slim

# Définir le répertoire de travail
WORKDIR /app

# Copier le fichier des dépendances
COPY requirements.txt .

# Installer les dépendances Python
RUN pip install --no-cache-dir -r requirements.txt

# Télécharger les données NLTK nécessaires
RUN python -c "import nltk; nltk.download('punkt'); nltk.download('punkt_tab'); nltk.download('stopwords'); nltk.download('wordnet')"

# Copier le code du preprocessor
COPY preprocessor.py .

# Commande à exécuter
CMD ["python", "preprocessor.py"]