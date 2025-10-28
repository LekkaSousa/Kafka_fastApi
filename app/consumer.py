import os
import json
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable


KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "mensagens_topico")
KAFKA_BROKERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
GROUP_ID = "grupo-consumidores-1" 

print(f"Iniciando Consumer... Conectando ao Kafka em {KAFKA_BROKERS}")

def create_consumer():
    """
    Tenta criar um consumidor Kafka, com retentativas,
    pois o Kafka pode demorar a ficar disponível.
    """
    max_retries = 10
    retry_delay = 5  
    
    for attempt in range(max_retries):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BROKERS.split(','),
                auto_offset_reset='earliest',  
                group_id=GROUP_ID,
                value_deserializer=lambda v: json.loads(v.decode('utf-8'))
            )
            print(f"INFO: [Consumer] Conectado ao Kafka no tópico '{KAFKA_TOPIC}' com sucesso!")
            return consumer
        except NoBrokersAvailable:
            print(f"WARN: [Consumer] Kafka não disponível. Tentativa {attempt + 1}/{max_retries}. Retentando em {retry_delay}s...")
            time.sleep(retry_delay)
            
    print("ERROR: [Consumer] Não foi possível conectar ao Kafka após várias tentativas.")
    return None

def start_consuming():
    """Inicia o loop de consumo de mensagens."""
    consumer = create_consumer()
    if not consumer:
        return 

    print(f"\n[Consumer] Aguardando mensagens no tópico '{KAFKA_TOPIC}'...")
    
    try:
        for message in consumer:
          
            print("----------------------------------------")
            print(f"📥 MENSAGEM RECEBIDA (Consumer):")
            print(f"   Tópico:    {message.topic}")
            print(f"   Partição:  {message.partition}")
            print(f"   Offset:    {message.offset}")
            print(f"   Timestamp: {message.timestamp}")
            print(f"   Conteúdo:  {message.value}")
            print("----------------------------------------\n")
    except KeyboardInterrupt:
        print("\n[Consumer] Encerrando...")
    finally:
        if consumer:
            consumer.close()

if __name__ == "__main__":
    start_consuming()