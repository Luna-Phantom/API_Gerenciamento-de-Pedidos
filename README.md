# FastAPI + Kafka + RabbitMQ com Docker Compose

Este projeto demonstra, de forma simples e funcional, dois modelos de mensageria:

- RabbitMQ como fila de trabalho
- Kafka como topico de eventos

Tudo sobe via Docker Compose para ficar facil de executar e explicar.

## O que foi feito

Foi criada uma API em FastAPI que:

1. recebe mensagens por HTTP
2. publica essas mensagens no Kafka ou no RabbitMQ
3. inicia dois consumidores em background
4. mostra em um endpoint as ultimas mensagens consumidas

O objetivo foi manter o exemplo pequeno o bastante para estudo, mas funcional o bastante para demonstrar o fluxo completo.

## Estrutura do projeto

```text
.
|-- app/
|   |-- __init__.py
|   |-- config.py
|   |-- kafka_service.py
|   |-- main.py
|   |-- message_store.py
|   |-- models.py
|   `-- rabbitmq_service.py
|-- .gitignore
|-- docker-compose.yml
|-- Dockerfile
|-- README.md
`-- requirements.txt
```

## Explicando cada arquivo

### `app/config.py`

Centraliza as variaveis de ambiente da aplicacao.

Foi criado para que a API descubra, sem valores fixos no codigo, onde estao:

- o broker Kafka
- o topico Kafka
- o RabbitMQ
- a fila RabbitMQ

Esses valores sao injetados pelo Docker Compose.

### `app/message_store.py`

Armazena em memoria as ultimas mensagens consumidas.

Foi usado `deque` com `Lock` porque:

- queremos manter apenas um historico pequeno
- os consumidores escrevem em paralelo
- a API precisa ler esse conteudo com seguranca

Esse armazenamento e apenas didatico. Em producao, o normal seria persistir em banco, log ou observabilidade.

### `app/models.py`

Define o modelo de entrada da API com Pydantic.

Foi criado um schema simples com o campo `message` para validar os `POST`.

Isso foi feito para:

- rejeitar mensagens vazias
- documentar melhor a API no Swagger
- manter o payload padronizado

### `app/kafka_service.py`

Implementa a integracao com o Kafka.

Responsabilidades deste arquivo:

- criar o producer Kafka
- publicar mensagens no topico configurado
- iniciar um consumer em thread separada
- tentar reconectar quando o broker ainda nao estiver pronto

Conceito demonstrado aqui:

- no Kafka a mensagem vai para um topico
- consumidores leem esse topico
- isso representa bem o modelo de eventos e stream

### `app/rabbitmq_service.py`

Implementa a integracao com o RabbitMQ.

Responsabilidades deste arquivo:

- abrir conexao com o RabbitMQ
- garantir que a fila exista
- publicar mensagens na fila
- iniciar um consumer em thread separada
- confirmar o processamento com `ack`

Conceito demonstrado aqui:

- no RabbitMQ a mensagem entra em uma fila
- um consumidor retira essa mensagem para processar
- isso representa bem o modelo de fila de trabalho

### `app/main.py`

E o ponto de entrada da aplicacao FastAPI.

O que ele faz:

- carrega configuracoes
- cria os servicos Kafka e RabbitMQ
- inicia os consumidores no startup
- encerra o producer Kafka no shutdown
- expoe as rotas HTTP

Rotas criadas:

- `GET /` resumo da API
- `GET /health` checagem simples da API
- `POST /publish/kafka` publica no Kafka
- `POST /publish/rabbitmq` publica no RabbitMQ
- `GET /messages` mostra mensagens consumidas

### `Dockerfile`

Cria a imagem da API.

O fluxo e:

1. usar `python:3.11-slim`
2. instalar dependencias do `requirements.txt`
3. copiar o codigo da pasta `app`
4. iniciar o Uvicorn na porta `8000`

### `docker-compose.yml`

Define os servicos do ambiente:

- `api`
- `zookeeper`
- `kafka`
- `rabbitmq`

Decisoes tomadas aqui:

- o Kafka usa uma configuracao estavel com ZooKeeper para facilitar a execucao local
- a API recebe os enderecos dos brokers por variaveis de ambiente
- o RabbitMQ usa a imagem com painel de administracao para facilitar demonstracao

O ZooKeeper foi incluido porque essa distribuicao do Kafka depende dele para coordenacao.

### `requirements.txt`

Lista as dependencias minimas do projeto:

- `fastapi`
- `uvicorn`
- `kafka-python`
- `pika`

## Como executar

Na raiz do projeto:

```bash
docker compose up --build
```

Depois disso, os acessos principais sao:

- API: <http://localhost:8000>
- Swagger: <http://localhost:8000/docs>
- RabbitMQ Management: <http://localhost:15672>

Credenciais padrao do RabbitMQ:

- usuario: `guest`
- senha: `guest`

## Como testar

### 1. Verificar a API

```bash
curl http://localhost:8000/health
```

### 2. Publicar no Kafka

```bash
curl -X POST http://localhost:8000/publish/kafka \
  -H "Content-Type: application/json" \
  -d '{"message":"evento enviado para o kafka"}'
```

### 3. Publicar no RabbitMQ

```bash
curl -X POST http://localhost:8000/publish/rabbitmq \
  -H "Content-Type: application/json" \
  -d '{"message":"mensagem enviada para a fila do rabbitmq"}'
```

### 4. Ver o consumo

```bash
curl http://localhost:8000/messages
```

Exemplo de retorno:

```json
{
  "items": [
    {
      "broker": "rabbitmq",
      "message": "mensagem enviada para a fila do rabbitmq",
      "received_at": "2026-06-09T12:00:00+00:00"
    },
    {
      "broker": "kafka",
      "message": "evento enviado para o kafka",
      "received_at": "2026-06-09T12:00:05+00:00"
    }
  ]
}
```

## Explicando os dois conceitos

### RabbitMQ

Neste projeto, o RabbitMQ representa a ideia de fila:

- a API envia a mensagem para uma fila
- o consumer retira essa mensagem
- a mensagem e confirmada com `ack`

Esse modelo e bom para trabalho assincrono, processamento de tarefas e distribuicao de carga.

### Kafka

Neste projeto, o Kafka representa a ideia de topico de eventos:

- a API publica a mensagem em um topico
- o consumer le o topico
- o broker trabalha bem como trilha de eventos

Esse modelo e bom para arquitetura orientada a eventos, integracao entre servicos e streaming.

## Simplificacoes intencionais

Para manter o exemplo didatico:

- a API e os consumidores rodam no mesmo container Python
- as mensagens consumidas ficam apenas em memoria
- nao foi adicionado banco de dados
- nao foram adicionados testes automatizados

