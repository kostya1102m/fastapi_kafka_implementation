import os
from dotenv import load_dotenv

load_dotenv()

class Settings:
    def __init__(self):
        self.DB_USER = os.getenv("DB_USER")
        self.DB_PASSWORD = os.getenv("DB_PASSWORD")
        self.DB_HOST = os.getenv("DB_HOST")
        self.DB_PORT = os.getenv("DB_PORT")
        self.DB_NAME = os.getenv("DB_NAME")
        self.SECRET_KEY = os.getenv("SECRET_KEY")
        
        #kafka_settings
        self.KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        self.KAFKA_TOPIC = os.getenv("KAFKA_TOPIC")
        self.KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP")
        
    def get_db_url(self):
        return (
            f"postgresql+asyncpg://{self.DB_USER}:{self.DB_PASSWORD}@"
            f"{self.DB_HOST}:{self.DB_PORT}/{self.DB_NAME}"
        )
    
    def get_kafka_config(self):
        return {
            "bootstrap_servers": self.KAFKA_BOOTSTRAP_SERVERS,
            "topic": self.KAFKA_TOPIC,
            "group_id": self.KAFKA_CONSUMER_GROUP
        }
        
settings = Settings()