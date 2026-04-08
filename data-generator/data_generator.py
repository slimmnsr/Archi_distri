import time
import traceback
from kafka import KafkaProducer

# Fichier CSV contenant les données
CSV_FILE_PATH = '/data/social_media_events.csv'
TOPIC_NAME = 'social_media_events'
KAFKA_SERVER = 'kafka:9092'

# Initialisation du producer Kafka
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER
    )
except Exception as e:
    print("Erreur initialisation producer:")
    traceback.print_exc()
    exit(1)

# Lecture du fichier et envoi itératif
try:
    with open(CSV_FILE_PATH, mode='r', encoding='utf-8') as file:
        header = file.readline() # ignorer l'en-tête
        for line in file:
            line = line.strip()
            if not line:
                continue
            # Envoi dans Kafka (Spark attend du CSV string)
            producer.send(TOPIC_NAME, value=line.encode('utf-8'))
            print(f"Envoyé à Kafka ")
            
            # Pause de 2 secondes entre chaque événement
            time.sleep(2)
            
except KeyboardInterrupt:
    print("\nArrêt manuel du producteur.")
except Exception as e:
    print(f"Erreur : {e}")
    traceback.print_exc()
finally:
    producer.flush()
    producer.close()