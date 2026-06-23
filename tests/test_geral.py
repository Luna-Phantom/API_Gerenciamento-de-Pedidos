from fastapi.testclient import TestClient
from app.main import app 

# Criar a instância de testes passando a instância do APP
client = TestClient(app)

# 1. Teste de criação: simula um POST e verifica o retorno
def test_criar_pedido():
    # Simulamos o envio do JSON que o usuário mandaria
    response = client.post(
        "/pedidos",
        json={
            "nome_cliente": "Fabricio Dias",
            "nome_produto": "Notebook",
            "quantidade": 1
        }
    )

    # Verifica se a requisição deu sucesso (código 200 é o padrão do FastAPI)
    assert response.status_code == 200
    
    data = response.json()
    # Verifica se os dados foram enviados corretamente
    assert data["nome_cliente"] == "Fabricio Dias"
    assert data["nome_produto"] == "Notebook"
    assert data["quantidade"] == 1
    
    assert data["status"] == "PENDENTE" # O status inicial PENDENTE
    assert "id" in data # Verifica se o MongoDB conseguiu gerar um ID

# 2. Teste de listagem: simula um GET e verifica se retorna uma lista
def test_listar_pedidos():
    response = client.get("/pedidos")
    
    assert response.status_code == 200
    
    assert isinstance(response.json(), list)