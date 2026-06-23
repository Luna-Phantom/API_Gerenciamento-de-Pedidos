import logging
import json
from contextlib import asynccontextmanager
from fastapi import FastAPI

from app.config import Settings
from app.kafka_service import KafkaService
from app.message_store import MessageStore
from app.rabbitmq_service import RabbitMQService
from app.models import PedidoCreate, PedidoResponse
from app.database import pedidos_collection

logging.basicConfig(level=logging.INFO)
settings = Settings.from_env()
store = MessageStore()

kafka_service = KafkaService(settings.kafka_bootstrap_servers, settings.kafka_topic, store)
rabbitmq_service = RabbitMQService(settings.rabbitmq_url, settings.rabbitmq_queue, store)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Inicia os consumidores ao ligar a API
    kafka_service.start_consumer()
    # rabbitmq_service.start_consumer()
    yield
    # Fecha as conexões ao desligar a API
    kafka_service.close()

# Cria a aplicação FastAPI
app = FastAPI(
    title="API de Gerenciamento de Pedidos",
    description="API que cadastra pedidos no MongoDB e publica eventos no Kafka e RabbitMQ.",
    version="1.0.0",
    lifespan=lifespan
)

@app.post("/pedidos", response_model=PedidoResponse)
def criar_pedido(pedido: PedidoCreate):
    pedido_dict = pedido.model_dump() # Converte pydantic para dict
    pedido_dict["status"] = "PENDENTE"
    
    # Salva no MongoDB
    resultado = pedidos_collection.insert_one(pedido_dict)
    pedido_id = str(resultado.inserted_id)
    
    # Prepara a mensagem para a mensageria
    mensagem = {
        "id": pedido_id,
        "nome_cliente": pedido.nome_cliente,
        "status": "PENDENTE"
    }
    mensagem_json = json.dumps(mensagem)
    
    # Publica nos Brokers
    rabbitmq_service.publish(mensagem_json)
    kafka_service.publish(mensagem_json)
    
    # Retorna ao usuário
    pedido_dict["id"] = pedido_id
    return pedido_dict

@app.get("/pedidos")
def listar_pedidos():
    # Busca todos os pedidos (ocultando o _id original do mongo)
    pedidos = list(pedidos_collection.find({}, {"_id": 0}))
    return pedidos