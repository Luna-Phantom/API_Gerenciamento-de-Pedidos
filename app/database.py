from pymongo import MongoClient
from app.config import Settings

config = Settings.from_env()

client = MongoClient(config.mongo_url)

db = client["techsolution_marica"]

pedidos_collection = db["pedidos"]