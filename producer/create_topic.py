from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import logging
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TOPIC_NAME = 'tweets-bruts'

def create_topic():
    """Crée le topic Kafka s'il n'existe pas"""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS
        )
        
        topic_list = [NewTopic(
            name=TOPIC_NAME,
            num_partitions=1,      # Une seule partition pour commencer
            replication_factor=1    # Facteur de réplication (1 car on a un seul broker)
        )]
        
        admin_client.create_topics(new_topics=topic_list, validate_only=False)
        logger.info(f"✅ Topic '{TOPIC_NAME}' créé avec succès")
        
    except TopicAlreadyExistsError:
        logger.info(f"ℹ️ Le topic '{TOPIC_NAME}' existe déjà")
    except Exception as e:
        logger.error(f"❌ Erreur lors de la création du topic: {e}")
    finally:
        admin_client.close()

if __name__ == "__main__":
    create_topic()