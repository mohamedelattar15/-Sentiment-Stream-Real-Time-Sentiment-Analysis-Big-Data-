-- postgres/init.sql
-- Ce script s'exécute automatiquement au premier démarrage de PostgreSQL
-- Note: La base de données 'sentiment_db' est déjà créée via la variable POSTGRES_DB

-- Table principale pour stocker les tweets et leurs analyses
CREATE TABLE IF NOT EXISTS tweets_analysis (
    id SERIAL PRIMARY KEY,
    tweet_id INTEGER,
    tweet_text TEXT,
    sentiment_predicted VARCHAR(20),
    sentiment_real VARCHAR(20),
    confidence FLOAT,
    entity VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Table pour stocker les métriques des modèles (optionnel)
CREATE TABLE IF NOT EXISTS model_metrics (
    id SERIAL PRIMARY KEY,
    model_name VARCHAR(50),
    accuracy FLOAT,
    precision FLOAT,
    recall FLOAT,
    f1_score FLOAT,
    trained_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Création d'index pour améliorer les performances des requêtes
CREATE INDEX IF NOT EXISTS idx_sentiment_predicted ON tweets_analysis(sentiment_predicted);
CREATE INDEX IF NOT EXISTS idx_created_at ON tweets_analysis(created_at);
CREATE INDEX IF NOT EXISTS idx_entity ON tweets_analysis(entity);

-- Vue pour les statistiques rapides (optionnel)
CREATE OR REPLACE VIEW sentiment_stats AS
SELECT 
    sentiment_predicted,
    COUNT(*) as count,
    AVG(confidence) as avg_confidence
FROM tweets_analysis
GROUP BY sentiment_predicted;

-- Insertion de données de test (optionnel, pour vérifier que tout fonctionne)
INSERT INTO tweets_analysis (tweet_id, tweet_text, sentiment_predicted, confidence, entity)
VALUES 
    (1, 'Test tweet positif', 'Positive', 0.95, 'test'),
    (2, 'Test tweet négatif', 'Negative', 0.89, 'test'),
    (3, 'Test tweet neutre', 'Neutral', 0.78, 'test')
ON CONFLICT (id) DO NOTHING;

-- Message de confirmation
DO $$
BEGIN
    RAISE NOTICE 'Base de données initialisée avec succès!';
END $$;