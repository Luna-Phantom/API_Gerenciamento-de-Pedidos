from pydantic import BaseModel

class PedidoCreate(BaseModel):
    nome_cliente: str
    nome_produto: str
    quantidade: int

class PedidoResponse(BaseModel):
    id: str
    nome_cliente: str
    nome_produto: str
    quantidade: int
    status: str = "PENDENTE"