from fastapi.testclient import TestClient
from app.main import app 

# Criar a instância de testes passando a instância do APP
client = TestClient(app)

# 1. Teste de criação
def test_criar_pedido_fabricio():
    response = client.post(
        "/pedidos",
        json={
            "nome_cliente": "Fabricio Dias",
            "nome_produto": "Notebook",
            "quantidade": 1
        }
    )
    assert response.status_code == 200
    
    data = response.json()
    assert data["nome_cliente"] == "Fabricio Dias"
    assert data["nome_produto"] == "Notebook"
    assert data["quantidade"] == 1
    assert data["status"] == "PENDENTE"
    assert "id" in data

# 2. Teste de criação
def test_criar_pedido_rafael():
    response = client.post(
        "/pedidos",
        json={
            "nome_cliente": "Rafael Luna",
            "nome_produto": "Smart TV 55 4K",
            "quantidade": 1
        }
    )
    assert response.status_code == 200
    
    data = response.json()
    assert data["nome_cliente"] == "Rafael Luna"
    assert data["nome_produto"] == "Smart TV 55 4K"
    assert data["quantidade"] == 1
    assert data["status"] == "PENDENTE"
    assert "id" in data

# 3. Teste de criação
def test_criar_pedido_marcio():
    response = client.post(
        "/pedidos",
        json={
            "nome_cliente": "Marcio Garrido",
            "nome_produto": "Drone DJI Mini 3",
            "quantidade": 2
        }
    )
    assert response.status_code == 200
    
    data = response.json()
    assert data["nome_cliente"] == "Marcio Garrido"
    assert data["nome_produto"] == "Drone DJI Mini 3"
    assert data["quantidade"] == 2
    assert data["status"] == "PENDENTE"
    assert "id" in data

# 4. Teste de listagem: simula um GET e verifica se retorna uma lista
def test_listar_pedidos():
    response = client.get("/pedidos")
    
    assert response.status_code == 200
    assert isinstance(response.json(), list)