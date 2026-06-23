from pydantic import BaseModel

# POST
class PedidoCreate(BaseModel):
    nome_cliente: str
    nome_produto: str
    quantidade: int

# GET
class PedidoResponse(BaseModel):
    id: str
    nome_cliente: str
    nome_produto: str
    quantidade: int
    status: str = "PENDENTE"