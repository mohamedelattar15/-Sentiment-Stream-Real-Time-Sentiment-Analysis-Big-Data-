"""
Script pour reconstruire le modèle comme un Pipeline sklearn complet
(TfidfVectorizer + LinearSVC) et le sauvegarder dans predictor/model.pkl

Ce pipeline prend du texte brut en entrée et retourne la prédiction directement.
"""
import pandas as pd
import pickle
from sklearn.pipeline import Pipeline
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.svm import LinearSVC
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score, classification_report
import os

# Chemins
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_PATH = os.path.join(BASE_DIR, 'data', 'twitter_training.csv')
OUTPUT_MODEL_PATH = os.path.join(BASE_DIR, 'predictor', 'model.pkl')

print(f"📁 Chargement des données depuis: {DATA_PATH}")
data = pd.read_csv(DATA_PATH, names=['ID', 'Entity', 'Sentiment', 'Text'])
data.dropna(subset=['Text'], inplace=True)

x = data['Text']
y = data['Sentiment']

x_train, x_test, y_train, y_test = train_test_split(x, y, test_size=0.2, random_state=42)

print("🔧 Création du Pipeline TfidfVectorizer + LinearSVC...")
pipeline = Pipeline([
    ('tfidf', TfidfVectorizer(ngram_range=(1, 2), min_df=2)),
    ('svc', LinearSVC())
])

print("🚀 Entraînement du modèle...")
pipeline.fit(x_train, y_train)

y_pred = pipeline.predict(x_test)
accuracy = accuracy_score(y_test, y_pred)
print(f"✅ Accuracy: {accuracy * 100:.2f}%")
print("\n📊 Rapport de classification:")
print(classification_report(y_test, y_pred))

print(f"\n💾 Sauvegarde du pipeline dans: {OUTPUT_MODEL_PATH}")
with open(OUTPUT_MODEL_PATH, 'wb') as f:
    pickle.dump(pipeline, f)

print("✅ Pipeline sauvegardé avec succès!")
print("   Le modèle accepte maintenant du texte brut directement en entrée.")
