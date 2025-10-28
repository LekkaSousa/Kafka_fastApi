import os
import json
import time
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "mensagens_topico")

KAFKA_BROKERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

print(f"Iniciando Producer... Conectando ao Kafka em {KAFKA_BROKERS}")

class Mensagem(BaseModel):
    nome: str
    texto: str

app = FastAPI()
producer = None


@app.on_event("startup")
def startup_event():
    """
    Tenta se conectar ao Kafka na inicialização da aplicação.
    Inclui retentativas, pois o Kafka pode demorar um pouco para subir no Docker Compose.
    """
    global producer
    max_retries = 10
    retry_delay = 5 
    
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKERS.split(','),
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            print(f"INFO: [Producer] Conectado ao Kafka em '{KAFKA_BROKERS}' com sucesso!")
            return
        except NoBrokersAvailable:
            print(f"WARN: [Producer] Kafka não disponível. Tentativa {attempt + 1}/{max_retries}. Retentando em {retry_delay}s...")
            time.sleep(retry_delay)
            
    print("ERROR: [Producer] Não foi possível conectar ao Kafka após várias tentativas.")

    producer = None

@app.on_event("shutdown")
def shutdown_event():
    """Fecha a conexão do producer ao encerrar a aplicação."""
    if producer:
        print("INFO: [Producer] Fechando conexão com o Kafka...")
        producer.close()



@app.post("/enviar")
def enviar_mensagem(mensagem: Mensagem):
    """
    Endpoint REST para receber um JSON e enviá-lo para o tópico Kafka.
    """
    if not producer:
        raise HTTPException(status_code=503, detail="Serviço Kafka indisponível (Producer não conectado).")

    try:
    
        dados_mensagem = mensagem.dict()
        
        print(f"INFO: [Producer] Enviando mensagem para o tópico '{KAFKA_TOPIC}': {dados_mensagem}")
        

        future = producer.send(KAFKA_TOPIC, value=dados_mensagem)
        

        record_metadata = future.get(timeout=10)
        
        return {
            "status": "sucesso",
            "topico": record_metadata.topic,
            "particao": record_metadata.partition,
            "offset": record_metadata.offset
        }
    except Exception as e:
        print(f"ERROR: [Producer] Erro ao enviar mensagem: {e}")
        raise HTTPException(status_code=500, detail=f"Erro ao enviar mensagem para o Kafka: {e}")

@app.get("/")
def root():
    return {"message": "FastAPI Producer está rodando. Use o endpoint POST /enviar"}