# Importa suporte a JSON para serializar e desserializar mensagens Kafka.
import json

# Importa logging para registrar tentativas, falhas e eventos operacionais.
import logging

# Importa time para esperar alguns segundos antes de tentar reconectar.
import time

# Importa lock para proteger o producer compartilhado e Thread para rodar o consumer em background.
from threading import Lock, Thread

# Importa as classes do cliente Kafka usadas para produzir e consumir mensagens.
from kafka import KafkaConsumer, KafkaProducer

# Importa a exceção específica lançada quando o broker ainda não está disponível.
from kafka.errors import NoBrokersAvailable

# Importa o armazenamento em memória onde o consumidor salva as mensagens recebidas.
from app.message_store import MessageStore


# Cria um logger deste módulo para registrar mensagens no terminal/log da aplicação.
logger = logging.getLogger(__name__)


# Serviço que concentra toda a lógica de integração com o Kafka.
class KafkaService:
    # Recebe a configuração do broker, do tópico e a referência ao storage em memória.
    def __init__(self, bootstrap_servers: str, topic: str, store: MessageStore) -> None:
        # Guarda o endereço do Kafka para uso do producer e do consumer.
        self.bootstrap_servers = bootstrap_servers
        # Guarda o nome do tópico onde as mensagens serão publicadas e lidas.
        self.topic = topic
        # Guarda a instância do storage onde o consumer salvará as mensagens consumidas.
        self.store = store
        # Inicialmente não existe producer conectado; ele será criado sob demanda.
        self._producer: KafkaProducer | None = None
        # Esse lock evita criar dois producers ao mesmo tempo em cenários concorrentes.
        self._producer_lock = Lock()

    # Inicia o consumidor Kafka em uma thread separada para não bloquear a API.
    def start_consumer(self) -> None:
        # Cria a thread apontando para o loop infinito de consumo.
        worker = Thread(
            target=self._consume_forever, daemon=True, name="kafka-consumer"
        )
        # Dá início à execução da thread em background.
        worker.start()

    # Publica uma nova mensagem no tópico Kafka configurado.
    def publish(self, message: str) -> None:
        # Obtém um producer já conectado ou cria um novo caso ainda não exista.
        producer = self._get_producer()
        # Monta o payload mínimo enviado para o Kafka em formato JSON.
        payload = {"broker": "kafka", "message": message}
        # Envia o payload para o tópico configurado.
        producer.send(self.topic, payload)
        # Força o envio imediato para reduzir latência na demonstração.
        producer.flush()

    # Fecha o producer Kafka quando a aplicação está encerrando.
    def close(self) -> None:
        # Entra na região crítica para alterar com segurança o producer compartilhado.
        with self._producer_lock:
            # Só tenta fechar se o producer realmente já tiver sido criado.
            if self._producer is not None:
                # Fecha conexões e buffers internos do cliente Kafka.
                self._producer.close()
                # Limpa a referência para permitir futura recriação se necessário.
                self._producer = None

    # Retorna um producer pronto para uso, criando-o se necessário.
    def _get_producer(self) -> KafkaProducer:
        # Garante que apenas uma thread por vez manipule a criação do producer.
        with self._producer_lock:
            # Se o producer já existe, reaproveita a mesma conexão.
            if self._producer is not None:
                return self._producer

            # Enquanto o Kafka não estiver disponível, continua tentando conectar.
            while True:
                try:
                    # Cria o producer informando o broker e como serializar os dados em bytes JSON.
                    self._producer = KafkaProducer(
                        bootstrap_servers=self.bootstrap_servers,
                        value_serializer=lambda value: json.dumps(value).encode(
                            "utf-8"
                        ),
                    )
                    # Retorna o producer assim que a conexão for criada com sucesso.
                    return self._producer
                except NoBrokersAvailable:
                    # Registra um aviso quando o broker ainda não subiu.
                    logger.warning(
                        "Kafka ainda nao esta disponivel para producao. Nova tentativa em 3s."
                    )
                    # Espera um pouco antes de tentar conectar novamente.
                    time.sleep(3)

    # Mantém um loop infinito de consumo do tópico Kafka.
    def _consume_forever(self) -> None:
        # O consumidor é refeito sempre que a conexão cai ou quando o broker ainda não está pronto.
        while True:
            # Começa sem consumer para podermos fechar com segurança no bloco finally.
            consumer = None
            try:
                # Cria o consumidor Kafka com o tópico, grupo e regras de leitura desejadas.
                consumer = KafkaConsumer(
                    self.topic,
                    bootstrap_servers=self.bootstrap_servers,
                    auto_offset_reset="earliest",
                    enable_auto_commit=True,
                    group_id="fastapi-brokers-demo",
                    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
                )

                # Itera continuamente sobre cada mensagem recebida do tópico.
                for record in consumer:
                    # Extrai do record o payload JSON já desserializado pelo cliente.
                    payload = record.value
                    # Salva no storage em memória apenas o broker e a mensagem textual.
                    self.store.add("kafka", payload["message"])
            except NoBrokersAvailable:
                # Registra aviso quando o broker ainda não está acessível para consumo.
                logger.warning(
                    "Kafka ainda nao esta disponivel para consumo. Nova tentativa em 3s."
                )
            except Exception:
                # Registra qualquer outra falha inesperada sem derrubar a API inteira.
                logger.exception("Falha inesperada no consumidor Kafka.")
            finally:
                # Se o consumidor foi criado, fecha a conexão antes de tentar de novo.
                if consumer is not None:
                    consumer.close()

            # Aguarda um pouco antes de recriar o consumer após uma falha.
            time.sleep(3)
