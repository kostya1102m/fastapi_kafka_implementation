import os
from dotenv import load_dotenv

load_dotenv()

class Settings:
    def __init__(self):
        
        self.DB_HOST = os.getenv('DB_HOST')
        self.DB_NAME = os.getenv('DB_NAME')
        self.DB_USER = os.getenv('DB_USER')
        self.DB_PASSWORD = os.getenv('DB_PASSWORD')
        self.DB_PORT = os.getenv('DB_PORT')
        
        self.KAFKA_BOOTSTRAP_HOST=os.getenv('KAFKA_BOOTSTRAP_HOST')
        self.KAFKA_BOOTSTRAP_PORT=os.getenv('KAFKA_BOOTSTRAP_PORT')
        self.KAFKA_TOPIC=os.getenv('KAFKA_TOPIC')
        
        
    @property
    def get_db_url(self) -> str:
        return (
            f"postgresql://{self.DB_USER}:{self.DB_PASSWORD}@"
            f"{self.DB_HOST}:{self.DB_PORT}/{self.DB_NAME}"
        )
        
    @property
    def get_kafka_url(self) -> str:
        return (
            f"{self.KAFKA_BOOTSTRAP_HOST}:{self.KAFKA_BOOTSTRAP_PORT}"
        )
        
settings = Settings()