# Importa uma fila de tamanho limitado para guardar só as últimas mensagens.
from collections import deque

# Importa utilitários para registrar data/hora em UTC nas mensagens consumidas.
from datetime import datetime, timezone

# Importa um lock para proteger acesso concorrente entre threads.
from threading import Lock


# Classe responsável por manter em memória as mensagens consumidas pela aplicação.
class MessageStore:
    # Inicializa o armazenamento definindo quantos itens no máximo serão mantidos.
    def __init__(self, max_items: int = 100) -> None:
        # Cria uma deque com limite de tamanho para descartar mensagens mais antigas automaticamente.
        self._messages = deque(maxlen=max_items)
        # Cria um lock para sincronizar leitura e escrita entre as threads dos consumidores e da API.
        self._lock = Lock()

    # Adiciona uma nova mensagem ao histórico em memória.
    def add(self, broker: str, message: str) -> None:
        # Monta o dicionário que representa uma mensagem consumida pela aplicação.
        item = {
            # Registra de qual broker a mensagem veio: kafka ou rabbitmq.
            "broker": broker,
            # Guarda o conteúdo textual da mensagem.
            "message": message,
            # Registra o horário exato em que a aplicação recebeu a mensagem.
            "received_at": datetime.now(timezone.utc).isoformat(),
        }
        # Entra na região crítica para evitar conflito com outras threads.
        with self._lock:
            # Insere a nova mensagem no começo da lista para mostrar as mais recentes primeiro.
            self._messages.appendleft(item)

    # Retorna uma cópia simples da lista de mensagens armazenadas.
    def list_all(self) -> list[dict[str, str]]:
        # Protege a leitura para não pegar a estrutura sendo alterada por outra thread.
        with self._lock:
            # Converte a deque em lista para facilitar a serialização da resposta HTTP.
            return list(self._messages)
