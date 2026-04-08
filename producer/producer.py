import pandas as pd
import json
import time
import logging
from kafka import KafkaProducer
import os

# Configuration du logging pour voir ce qui se passe
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Configuration Kafka
KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC = 'tweets-bruts'  # Nom du topic Kafka
CSV_PATH = os.environ.get('CSV_PATH', '/data/twitter_training.csv')

class TweetProducer:
    def __init__(self):
        """Initialise le producer Kafka"""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda v: str(v).encode('utf-8') if v else None,
                acks='all',  # Attendre la confirmation que le message est bien reçu
                retries=3     # Réessayer en cas d'échec
            )
            logger.info(f"✅ Connecté à Kafka sur {KAFKA_BOOTSTRAP_SERVERS}")
        except Exception as e:
            logger.error(f"❌ Erreur de connexion à Kafka: {e}")
            raise
    
    def read_csv_and_send(self, csv_path):
        """
        Lit le fichier CSV et envoie chaque ligne à Kafka
        Format du CSV: tweet_id, entity, sentiment, tweet_content
        """
        try:
            # Lire le fichier CSV avec pandas
            # On spécifie les noms de colonnes car le fichier n'a pas d'en-tête
            df = pd.read_csv(csv_path, 
                             names=['tweet_id', 'entity', 'sentiment', 'tweet_content'],
                             encoding='utf-8')
            
            logger.info(f"📁 Fichier CSV chargé: {len(df)} tweets trouvés")
            
            # Compter pour le suivi
            total_tweets = len(df)
            sent_count = 0
            
            # Parcourir chaque ligne du DataFrame
            for index, row in df.iterrows():
                # Créer un message JSON
                message = {
                    'tweet_id': int(row['tweet_id']),
                    'entity': str(row['entity']),
                    'sentiment': str(row['sentiment']),
                    'tweet_content': str(row['tweet_content']),
                    'timestamp': time.time(),
                    'source_file': os.path.basename(csv_path)
                }
                
                # Envoyer à Kafka
                # Utiliser l'ID comme clé pour garantir l'ordre des messages d'un même tweet
                future = self.producer.send(
                    KAFKA_TOPIC,
                    key=row['tweet_id'],
                    value=message
                )
                
                # Vérifier que l'envoi a réussi
                try:
                    record_metadata = future.get(timeout=10)
                    sent_count += 1
                    
                    # Afficher la progression tous les 1000 tweets
                    if sent_count % 1000 == 0:
                        logger.info(f"📤 {sent_count}/{total_tweets} tweets envoyés")
                        
                except Exception as e:
                    logger.error(f"❌ Erreur d'envoi du tweet {row['tweet_id']}: {e}")
                
                # Petite pause pour simuler un flux temps réel
                # (à ajuster selon vos besoins - 0.1 seconde = 10 tweets par seconde)
                time.sleep(0.1)
            
            # Forcer l'envoi de tous les messages en attente
            self.producer.flush()
            logger.info(f"✅ Terminé! {sent_count}/{total_tweets} tweets envoyés avec succès")
            
        except FileNotFoundError:
            logger.error(f"❌ Fichier CSV non trouvé: {csv_path}")
        except Exception as e:
            logger.error(f"❌ Erreur lors du traitement: {e}")
    
    def close(self):
        """Ferme proprement le producer"""
        if self.producer:
            self.producer.close()
            logger.info("🔌 Connexion Kafka fermée")

def main():
    """Fonction principale"""
    logger.info("🚀 Démarrage du Producer Service...")
    
    # Vérifier que le fichier CSV existe
    if not os.path.exists(CSV_PATH):
        logger.error(f"❌ Le fichier {CSV_PATH} n'existe pas!")
        logger.info("💡 Assurez-vous d'avoir monté le volume ./data:/data dans docker-compose")
        return
    
    # Créer le producer et envoyer les données
    producer = None
    try:
        producer = TweetProducer()
        producer.read_csv_and_send(CSV_PATH)
    except KeyboardInterrupt:
        logger.info("🛑 Arrêt demandé par l'utilisateur")
    except Exception as e:
        logger.error(f"❌ Erreur inattendue: {e}")
    finally:
        if producer:
            producer.close()
    
    logger.info("👋 Producer Service arrêté")

if __name__ == "__main__":
    main()