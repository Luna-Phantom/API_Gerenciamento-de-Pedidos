# Importa suporte a JSON para transformar as mensagens em texto serializado.
import json

# Importa logging para registrar falhas e tentativas de reconexão.
import logging

# Importa time para aguardar antes de repetir tentativas após erro.
import time

# Importa Thread para rodar o consumidor RabbitMQ em background.
from threading import Thread

# Importa a biblioteca cliente usada para conexão e consumo do RabbitMQ.
import pika

# Importa o storage em memória usado para guardar as mensagens consumidas.
from app.message_store import MessageStore


# Cria um logger deste módulo para avisos e erros do RabbitMQ.
logger = logging.getLogger(__name__)


# Serviço que concentra a publicação e o consumo via RabbitMQ.
class RabbitMQService:
    # Guarda a URL de conexão, a fila e o storage em memória.
    def __init__(self, url: str, queue: str, store: MessageStore) -> None:
        # Salva a URL AMQP completa usada para abrir conexão com o broker.
        self.url = url
        # Salva o nome da fila usada na publicação e no consumo.
        self.queue = queue
        # Salva a referência ao storage onde as mensagens consumidas serão registradas.
        self.store = store

    # Inicia o consumidor RabbitMQ em uma thread separada.
    def start_consumer(self) -> None:
        # Cria a thread apontando para o loop infinito de consumo.
        worker = Thread(
            target=self._consume_forever, daemon=True, name="rabbitmq-consumer"
        )
        # Inicia a thread em background para não bloquear a aplicação web.
        worker.start()

    # Publica uma mensagem na fila RabbitMQ configurada.
    def publish(self, message: str) -> None:
        # Começa sem conexão aberta para poder fechar com segurança no finally.
        connection = None
        try:
            # Abre uma conexão AMQP com base na URL configurada.
            connection = pika.BlockingConnection(pika.URLParameters(self.url))
            # Obtém um canal da conexão para declarar fila e publicar mensagem.
            channel = connection.channel()
            # Garante que a fila exista antes de enviar mensagens para ela.
            channel.queue_declare(queue=self.queue, durable=True)
            # Serializa o payload em JSON para enviar ao RabbitMQ.
            payload = json.dumps({"broker": "rabbitmq", "message": message})
            # Publica a mensagem na fila padrão, marcando-a como persistente.
            channel.basic_publish(
                exchange="",
                routing_key=self.queue,
                body=payload,
                properties=pika.BasicProperties(delivery_mode=2),
            )
        finally:
            # Fecha a conexão caso ela tenha sido aberta com sucesso.
            if connection is not None and connection.is_open:
                connection.close()

    # Mantém um loop infinito de consumo da fila RabbitMQ.
    def _consume_forever(self) -> None:
        # O loop recria a conexão sempre que houver indisponibilidade ou falha inesperada.
        while True:
            # Começa sem conexão para podermos fechar no bloco finally com segurança.
            connection = None
            try:
                # Abre uma conexão AMQP com o broker RabbitMQ.
                connection = pika.BlockingConnection(pika.URLParameters(self.url))
                # Abre um canal a partir da conexão para declarar e consumir a fila.
                channel = connection.channel()
                # Garante a existência da fila antes de iniciar o consumo.
                channel.queue_declare(queue=self.queue, durable=True)
                # Limita o prefetch para processar uma mensagem por vez neste exemplo.
                channel.basic_qos(prefetch_count=1)

                # Define a função chamada sempre que uma nova mensagem chega na fila.
                def callback(ch, method, _properties, body: bytes) -> None:
                    # Converte o corpo da mensagem de bytes para JSON Python.
                    payload = json.loads(body.decode("utf-8"))
                    # Registra no storage que a aplicação recebeu essa mensagem do RabbitMQ.
                    self.store.add("rabbitmq", payload["message"])
                    # Envia o ack para o broker confirmando que a mensagem foi processada.
                    ch.basic_ack(delivery_tag=method.delivery_tag)

                # Associa a fila ao callback que processará cada mensagem recebida.
                channel.basic_consume(queue=self.queue, on_message_callback=callback)
                # Entra no loop bloqueante de consumo até ocorrer falha ou parada da conexão.
                channel.start_consuming()
            except pika.exceptions.AMQPConnectionError:
                # Registra aviso quando o RabbitMQ ainda não está disponível para conexão.
                logger.warning(
                    "RabbitMQ ainda nao esta disponivel. Nova tentativa em 3s."
                )
            except Exception:
                # Registra qualquer erro inesperado sem encerrar a API inteira.
                logger.exception("Falha inesperada no consumidor RabbitMQ.")
            finally:
                # Fecha a conexão caso ela ainda esteja aberta antes de tentar novamente.
                if connection is not None and connection.is_open:
                    connection.close()

            # Aguarda um pouco antes de reabrir a conexão e retomar o consumo.
            time.sleep(3)
