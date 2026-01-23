from sqlalchemy import create_engine, MetaData, Table, Column, Integer, String, Float, Boolean, BigInteger
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from sqlalchemy.dialects.postgresql import DOUBLE_PRECISION
from config import settings

Base = declarative_base()


TYPE_MAPPING = {   
    "string": String,
    "text": String,
    "integer": Integer,
    "bigint": BigInteger,
    "float": Float,
    "double": DOUBLE_PRECISION,
    "boolean": Boolean,
}

DATABASE_URL = settings.get_db_url
engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

metadata = MetaData()

def create_table_from_schema(table_name: str, columns_schema: list):
    """Создает таблицу динамически на основе схемы колонок"""
    columns = [Column('id', Integer, primary_key=True, autoincrement=True)]
    
    for col_schema in columns_schema:
        col_name = col_schema['name']
        col_type = col_schema['type']
        
        # get sqlalchemy type from mapping list
        sqlalchemy_type = TYPE_MAPPING.get(col_type.lower(), String)
    
        column = Column(col_name, sqlalchemy_type)
        columns.append(column)

    table = Table(table_name, metadata, *columns, extend_existing=True)
    
    table.create(bind=engine, checkfirst=True)
    
    return table