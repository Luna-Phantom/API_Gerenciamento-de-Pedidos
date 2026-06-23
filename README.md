# API de Gerenciamento de Pedidos (Mensageria e NoSQL)

Este projeto(Prova P2) é uma API desenvolvida em FastAPI para o gerenciamento de pedidos.

## 🚀 Tecnologias Utilizadas

* **API:** FastAPI (Python 3.11)
* **Banco de Dados:** MongoDB
* **Mensageria:** RabbitMQ e Apache Kafka (com Zookeeper)
* **Conteinerização:** Docker e Docker Compose
* **Testes Automatizados:** Pytest

## ⚙️ Arquitetura e Regra de Negócio

Ao cadastrar um pedido via método `POST`, a aplicação executa o seguinte fluxo automatizado:
1. Gera um identificador único (`_id`) para o pedido.
2. Armazena os dados do pedido (com o status inicial definido como `PENDENTE`) no **MongoDB**.
3. Publica uma mensagem contendo as informações mínimas do pedido em uma fila do **RabbitMQ**.
4. Publica um evento de registro no tópico do **Kafka** para consumo por outros sistemas.

---

## 💻 Como Executar o Projeto

Certifique-se de ter o Docker e o Docker Compose instalados. Toda a infraestrutura (banco de dados, brokers e a própria API) sobe por meio de um único comando.

Na raiz do projeto, execute:
```bash
docker-compose up -d --build
```

Acessos Locais:

- Swagger: http://localhost:8000/docs
- Painel do RabbitMQ: http://localhost:15672 (Usuário: guest | Senha: guest)
- MongoDB: mongodb://localhost:27018

🧪 Executando os Testes Automatizados
Com os containers em execução, valide as regras de negócio e a integração rodando a suíte de testes (que insere dados reais e valida os retornos HTTP e do banco de dados):

```bash
docker-compose exec api pytest tests/test_geral.py
```
🎧 Consumindo os Eventos
1. Verificando o Apache Kafka
Para comprovar que o evento está sendo publicado para o consumo de outros sistemas, abra um terminal e execute o consumidor nativo do Kafka escutando o tópico configurado:

```bash
docker-compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic pedidos_criados --from-beginning
```
Ao criar um pedido no Swagger, o evento em formato JSON aparecerá em tempo real neste terminal.

2. Verificando o RabbitMQ
Para visualizar a mensagem mínima de identificação roteada para a fila de trabalho:

- Acesse o painel do RabbitMQ (http://localhost:15672).
- Vá até a aba Queues e acesse a fila pedidos_criados.
- Utilize a opção Get Message(s) para visualizar o Payload contendo o ID, Nome do Cliente e Status.

📸 Screenshots do funcionamento

O projeto também possui uma pasta com diversas screenshots contendo capturas que comprovem a funcionalidade do mesmo.
