# Importa o decorator que facilita criar uma classe só para agrupar dados.
from dataclasses import dataclass

# Importa o módulo usado para ler variáveis de ambiente do sistema/container.
import os


# Define uma classe de configuração enxuta, com slots, para guardar os valores da aplicação.
@dataclass(slots=True)
class Settings:
    # Endereço do broker Kafka usado pela API e pelo consumidor.
    kafka_bootstrap_servers: str
    # Nome do tópico Kafka em que as mensagens serão publicadas.
    kafka_topic: str
    # URL completa de conexão com o RabbitMQ.
    rabbitmq_url: str
    # Nome da fila RabbitMQ usada no exemplo.
    rabbitmq_queue: str
    mongo_url: str

    # Cria uma instância de Settings lendo tudo do ambiente atual.
    @classmethod
    def from_env(cls) -> "Settings":
        # Retorna a classe preenchida com valores do ambiente ou com defaults locais.
        return cls(
            # Lê o host/porta do Kafka; se não existir, usa o endpoint local para testes.
            kafka_bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"
            ),
            # Lê o nome do tópico Kafka; se não existir, usa o tópico padrão da demo.
            kafka_topic=os.getenv("KAFKA_TOPIC", "demo-events"),
            # Lê a URL AMQP do RabbitMQ; se não existir, usa a URL local padrão.
            rabbitmq_url=os.getenv(
                "RABBITMQ_URL", "amqp://guest:guest@localhost:5672/%2F"
            ),
            # Lê o nome da fila RabbitMQ; se não existir, usa a fila padrão da demo.
            rabbitmq_queue=os.getenv("RABBITMQ_QUEUE", "demo-events"),
            # Lê do Docker. Se rodar fora do Docker, usa localhost:27018
            mongo_url=os.getenv("MONGO_URL", "mongodb://localhost:27018")
        )
