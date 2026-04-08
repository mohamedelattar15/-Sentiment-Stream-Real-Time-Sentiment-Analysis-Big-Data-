import json
import logging
import re
import time
from kafka import KafkaConsumer, KafkaProducer
import nltk
from nltk.corpus import stopwords
from nltk.stem import WordNetLemmatizer
from nltk.tokenize import word_tokenize
import os

MAX_RETRIES = 10
RETRY_DELAY = 6  # secondes entre chaque tentative

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration Kafka
KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
INPUT_TOPIC = os.environ.get('INPUT_TOPIC', 'tweets-bruts')
OUTPUT_TOPIC = os.environ.get('OUTPUT_TOPIC', 'tweets-prets')
GROUP_ID = 'preprocessor-group'

class TextPreprocessor:
    """Classe pour nettoyer et préparer les textes des tweets"""
    
    def __init__(self):
        """Initialise les outils NLTK"""
        logger.info("🔄 Initialisation du préprocesseur NLTK...")
        
        # Télécharger les ressources NLTK si nécessaire
        try:
            self.stop_words = set(stopwords.words('english'))
            self.lemmatizer = WordNetLemmatizer()
            logger.info("✅ NLTK initialisé avec succès")
        except Exception as e:
            logger.error(f"❌ Erreur lors de l'initialisation NLTK: {e}")
            # Fallback: créer un ensemble vide si les stopwords ne sont pas disponibles
            self.stop_words = set()
            self.lemmatizer = None
    
    def clean_text(self, text):
        """
        Nettoie le texte d'un tweet
        - Supprime les URLs, mentions, caractères spéciaux
        - Convertit en minuscules
        - Supprime la ponctuation
        """
        if not isinstance(text, str):
            return ""
        
        # Convertir en minuscules
        text = text.lower()
        
        # Supprimer les URLs
        text = re.sub(r'http\S+|www\S+|https\S+', '', text, flags=re.MULTILINE)
        
        # Supprimer les mentions @utilisateur
        text = re.sub(r'@\w+', '', text)
        
        # Supprimer les hashtags (mais garder le mot)
        text = re.sub(r'#(\w+)', r'\1', text)
        
        # Supprimer la ponctuation et les chiffres
        text = re.sub(r'[^\w\s]', ' ', text)
        text = re.sub(r'\d+', '', text)
        
        # Supprimer les espaces multiples
        text = re.sub(r'\s+', ' ', text).strip()
        
        return text
    
    def tokenize_and_lemmatize(self, text):
        """
        Tokenise le texte et applique la lemmatisation
        """
        try:
            # Tokenisation
            tokens = word_tokenize(text)
            
            # Supprimer les stop words et les mots trop courts
            tokens = [token for token in tokens 
                     if token not in self.stop_words and len(token) > 2]
            
            # Lemmatisation (si disponible)
            if self.lemmatizer:
                tokens = [self.lemmatizer.lemmatize(token) for token in tokens]
            
            return tokens
        except Exception as e:
            logger.error(f"❌ Erreur lors de la tokenisation: {e}")
            # En cas d'erreur, retourner le texte brut splité
            return text.split()
    
    def process_tweet(self, tweet_data):
        """
        Traite un tweet complet
        - Nettoie le texte
        - Tokenise
        - Retourne un dictionnaire avec les données originales + texte nettoyé
        """
        try:
            # Récupérer le texte original
            original_text = tweet_data.get('tweet_content', '')
            
            # Nettoyer le texte
            cleaned_text = self.clean_text(original_text)
            
            # Tokeniser et lemmatiser
            tokens = self.tokenize_and_lemmatize(cleaned_text)
            
            # Reconstruire le texte nettoyé (pour Spark ML)
            processed_text = ' '.join(tokens)
            
            # Créer le nouveau message avec les données traitées
            processed_tweet = tweet_data.copy()
            processed_tweet['original_tweet'] = original_text
            processed_tweet['processed_tweet'] = processed_text
            processed_tweet['tokens'] = tokens
            processed_tweet['token_count'] = len(tokens)
            processed_tweet['processed_at'] = time.time()
            
            logger.debug(f"✅ Tweet {tweet_data.get('tweet_id')} traité: {processed_text[:50]}...")
            
            return processed_tweet
            
        except Exception as e:
            logger.error(f"❌ Erreur lors du traitement du tweet {tweet_data.get('tweet_id')}: {e}")
            # En cas d'erreur, retourner le tweet original avec un texte vide
            tweet_data['processed_tweet'] = ""
            tweet_data['error'] = str(e)
            return tweet_data

class PreprocessorService:
    """Service qui consomme les tweets de Kafka, les nettoie et les republie"""
    
    def __init__(self):
        """Initialise le consumer et le producer Kafka"""
        logger.info("🚀 Démarrage du Preprocessor Service...")

        # Compteurs en attributs d'instance pour être accessibles dans cleanup()
        self.message_count = 0
        self.error_count = 0

        # Initialiser le préprocesseur de texte
        self.text_processor = TextPreprocessor()
        
        # Configurer le consumer Kafka (avec retry)
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                self.consumer = KafkaConsumer(
                    INPUT_TOPIC,
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    group_id=GROUP_ID,
                    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                    key_deserializer=lambda m: m.decode('utf-8') if m else None,
                    auto_offset_reset='earliest',
                    enable_auto_commit=True,
                    max_poll_records=100
                )
                logger.info(f"✅ Consumer connecté à {KAFKA_BOOTSTRAP_SERVERS}, topic: {INPUT_TOPIC}")
                break
            except Exception as e:
                logger.warning(f"⏳ Tentative {attempt}/{MAX_RETRIES} - Kafka pas prêt: {e}")
                if attempt == MAX_RETRIES:
                    raise
                time.sleep(RETRY_DELAY)

        # Configurer le producer Kafka (avec retry)
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    key_serializer=lambda v: str(v).encode('utf-8') if v else None,
                    acks='all'
                )
                logger.info(f"✅ Producer connecté à {KAFKA_BOOTSTRAP_SERVERS}")
                break
            except Exception as e:
                logger.warning(f"⏳ Tentative {attempt}/{MAX_RETRIES} - Producer Kafka: {e}")
                if attempt == MAX_RETRIES:
                    raise
                time.sleep(RETRY_DELAY)
    
    def process_messages(self):
        """
        Boucle principale: lit les messages, les traite et les renvoie
        """
        logger.info(f"👂 En attente de messages sur le topic '{INPUT_TOPIC}'...")
        
        self.message_count = 0
        self.error_count = 0

        try:
            for message in self.consumer:
                # Récupérer les données du tweet
                tweet_data = message.value
                tweet_id = tweet_data.get('tweet_id', 'inconnu')
                
                logger.info(f"📥 Réception du tweet {tweet_id}")
                
                # Traiter le tweet (nettoyage)
                processed_tweet = self.text_processor.process_tweet(tweet_data)
                
                # Envoyer le résultat dans le topic de sortie
                future = self.producer.send(
                    OUTPUT_TOPIC,
                    key=str(tweet_id),
                    value=processed_tweet
                )
                
                # Vérifier que l'envoi a réussi
                try:
                    record_metadata = future.get(timeout=10)
                    self.message_count += 1
                    logger.info(f"📤 Tweet {tweet_id} envoyé vers {OUTPUT_TOPIC}")
                except Exception as e:
                    self.error_count += 1
                    logger.error(f"❌ Erreur d'envoi du tweet {tweet_id}: {e}")

                # Afficher des statistiques périodiques
                if self.message_count % 100 == 0 and self.message_count > 0:
                    logger.info(f"📊 Statistiques: {self.message_count} tweets traités, {self.error_count} erreurs")
                
        except KeyboardInterrupt:
            logger.info("🛑 Arrêt demandé par l'utilisateur")
        except Exception as e:
            logger.error(f"❌ Erreur dans la boucle principale: {e}")
        finally:
            self.cleanup()
    
    def cleanup(self):
        """Ferme proprement les connexions"""
        logger.info("🧹 Nettoyage des connexions...")
        
        if self.consumer:
            self.consumer.close()
            logger.info("🔌 Consumer fermé")
        
        if self.producer:
            self.producer.flush()
            self.producer.close()
            logger.info("🔌 Producer fermé")
        
        logger.info(f"📊 Total final: {self.message_count} tweets traités, {self.error_count} erreurs")

def main():
    """Fonction principale"""
    service = None
    try:
        service = PreprocessorService()
        service.process_messages()
    except Exception as e:
        logger.error(f"❌ Erreur fatale: {e}")
        if service:
            service.cleanup()

if __name__ == "__main__":
    main()