import os
from dotenv import load_dotenv

load_dotenv()

class Settings:
    def __init__(self):
        
        self.POSTGRES_HOST = os.getenv('POSTGRES_HOST')
        self.POSTGRES_DB = os.getenv('POSTGRES_DB')
        self.POSTGRES_USER = os.getenv('POSTGRES_USER')
        self.POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD')
        self.POSTGRES_PORT = os.getenv('POSTGRES_PORT')
        
        self.KAFKA_BOOTSTRAP_HOST=os.getenv('KAFKA_BOOTSTRAP_HOST')
        self.KAFKA_BOOTSTRAP_PORT=os.getenv('KAFKA_BOOTSTRAP_PORT')
        # self.KAFKA_TOPIC=os.getenv('KAFKA_TOPIC')
        
        
    @property
    def get_db_url(self) -> str:
        return f"postgresql+psycopg2://{self.POSTGRES_USER}:{self.POSTGRES_PASSWORD}@{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"

    @property
    def get_kafka_url(self) -> str:
        return f"{self.KAFKA_BOOTSTRAP_HOST}:{self.KAFKA_BOOTSTRAP_PORT}"
        
settings = Settings()