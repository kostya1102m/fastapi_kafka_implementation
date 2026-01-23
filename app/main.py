from fastapi import FastAPI, HTTPException, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, validator
from typing import List, Any, Optional, Dict
from kafka import KafkaProducer
import json
from sqlalchemy import create_engine, inspect, text
import models
from config import settings

app = FastAPI()


engine = create_engine(settings.get_db_url)

# producer
producer = KafkaProducer(
    bootstrap_servers=[settings.get_kafka_url],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

class ColumnSchema(BaseModel):
    """Схема для описания колонки таблицы"""
    name: str = Field(..., description="Имя колонки")
    type: str = Field(
        default="string",
        description="Тип данных колонки (string, integer, float, double, boolean, bigint)"
    )
    
    @validator('name')
    def validate_name(cls, v):
        if not v.isidentifier():
            raise ValueError(f"Неверное имя колонки: {v}")
        return v
    
    @validator('type')
    def validate_type(cls, v):
        allowed_types = list(models.TYPE_MAPPING.keys())
        if v.lower() not in allowed_types:
            raise ValueError(f"Неверный тип данных. Допустимые типы: {', '.join(allowed_types)}")
        return v.lower()

class TablePayload(BaseModel):
    table: str = Field(..., description="Имя таблицы")
    columns: List[ColumnSchema] = Field(..., description="Список колонок с их типами")
    rows: List[List[Any]] = Field(..., description="Строки данных")
    
    @validator('table')
    def validate_table_name(cls, v):
        if not v.isidentifier():
            raise ValueError("Неверное имя таблицы")
        return v
    
    @validator('rows')
    def validate_rows(cls, v, values):
        if not v:
            raise ValueError("Список строк не может быть пустым")
        
        if 'columns' not in values:
            return v
        
        columns_count = len(values['columns'])
        
        for i, row in enumerate(v):
            if len(row) != columns_count:
                raise ValueError(
                    f"Строка {i} содержит {len(row)} значений, ожидается {columns_count}"
                )
            
            # validation
            for j, value in enumerate(row):
                if value is not None:
                    col_type = values['columns'][j].type
                    try:
                        # check instance
                        if col_type in ['integer', 'bigint']:
                            int(value)
                        elif col_type in ['float', 'double']:
                            float(value)
                        elif col_type == 'boolean':
                            if not isinstance(value, bool) and value not in ['true', 'false', '0', '1', 0, 1]:
                                raise ValueError(f"Неверное булево значение: {value}")
                    except (ValueError, TypeError):
                        raise ValueError(
                            f"Неверное значение в строке {i}, колонка '{values['columns'][j].name}'. "
                            f"Ожидается тип: {col_type}, получено: {type(value).__name__}"
                        )
        
        return v

@app.post("/send", summary="Отправить данные таблицы в Kafka")
async def send_table(payload: TablePayload):
    """
    Отправляет данные таблицы в Kafka топик для последующей обработки consumer'ом.
    Consumer автоматически пропускает дубликаты при вставке - это если указать явно поле id со значением.
    """
    # подготовка данных для kafka
    kafka_data = {
        "table": payload.table,
        "columns": [{"name": col.name, "type": col.type} for col in payload.columns],
        "rows": payload.rows
    }
    
    producer.send("tables_topic", kafka_data)
    producer.flush()

    return JSONResponse(status_code=200,
        content={
        "Вставлено строк": len(payload.rows),
        "Таблица": payload.table,
        "Количество полей": len(payload.columns),
        "Типы полей": {col.name: col.type for col in payload.columns},
    }
    )

@app.get("/tables", summary="Получить список всех таблиц в БД")
async def get_tables():
    """
    Возвращает список всех таблиц в базе данных.
    """
    try:
        inspector = inspect(engine)
        tables = inspector.get_table_names()
        return {"tables": tables}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Ошибка при получении таблиц: {str(e)}")

@app.get("/table_data", summary="Получить данные из таблицы")
async def get_table_data(table_name: str, limit: int = 100):
    """
    Возвращает данные из указанной таблицы.
    """
    try:
        inspector = inspect(engine)
        
        if table_name not in inspector.get_table_names():
            raise HTTPException(status_code=404, detail=f"Таблица '{table_name}' не найдена")
        
        with engine.connect() as conn:
            result = conn.execute(text(f"SELECT * FROM {table_name} LIMIT {limit}"))
            columns = result.keys()
            rows = [dict(zip(columns, row)) for row in result]
        
        return {
            "table": table_name,
            "total_rows": len(rows),
            "data": rows
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Ошибка при получении данных: {str(e)}")

@app.get("/count", summary="Получить количество строк в таблице")
async def get_table_count(table_name: str):
    """
    Возвращает количество строк в указанной таблице.
    """
    try:
        inspector = inspect(engine)
        
        if table_name not in inspector.get_table_names():
            raise HTTPException(status_code=404, detail=f"Таблица '{table_name}' не найдена")
        
        with engine.connect() as conn:
            result = conn.execute(text(f"SELECT COUNT(*) as count FROM {table_name}"))
            count = result.fetchone()[0]
        
        return {
            "table": table_name,
            "row_count": count
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Ошибка при получении количества: {str(e)}")