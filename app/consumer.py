from kafka import KafkaConsumer
import json
from sqlalchemy import create_engine, MetaData, Table, Column, Integer, String, Float, Boolean, BigInteger, inspect, text
from sqlalchemy.dialects.postgresql import DOUBLE_PRECISION
from sqlalchemy.exc import IntegrityError
import traceback
from typing import List, Dict, Any

from config import settings

engine = create_engine(settings.get_db_url)
metadata = MetaData()


TYPE_MAPPING = {
    "string": String,
    "text": String,
    "integer": Integer,
    "bigint": BigInteger,
    "float": Float,
    "double": DOUBLE_PRECISION,
    "boolean": Boolean,
}

REVERSE_TYPE_MAPPING = {
    "VARCHAR": "string",
    "TEXT": "string",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "FLOAT": "float",
    "DOUBLE PRECISION": "double",
    "BOOLEAN": "boolean",
}

def get_existing_schema(table_name: str) -> List[Dict]:
    """Получить существующую схему таблицы"""
    inspector = inspect(engine)
    
    if table_name not in inspector.get_table_names():
        return []
    
    columns = inspector.get_columns(table_name)
    schema = []
    
    for col in columns:
        if col['name'] != 'id':
            col_type = str(col['type'])
            # Приводим тип к нашему формату
            sql_type = REVERSE_TYPE_MAPPING.get(col_type.upper(), "string")
            schema.append({
                "name": col['name'],
                "type": sql_type
            })
    
    return schema

def create_or_update_table(table_name: str, new_schema: List[Dict]) -> Table:
    """Создать или обновить таблицу"""
    inspector = inspect(engine)
    
    # Получаем существующую схему
    existing_schema = get_existing_schema(table_name)
    
    # Если таблица не существует - создаем
    if not existing_schema:
        columns = [Column('id', Integer, primary_key=True, autoincrement=True)]
        
        for col_schema in new_schema:
            col_name = col_schema['name']
            col_type = TYPE_MAPPING.get(col_schema['type'].lower(), String)
            columns.append(Column(col_name, col_type))
        
        table = Table(table_name, metadata, *columns)
        table.create(bind=engine)
        print(f"Создана новая таблица '{table_name}'")
        return table
    
    # Если таблица существует - проверяем схему
    existing_cols = {col['name']: col['type'] for col in existing_schema}
    new_cols = {col['name']: col['type'] for col in new_schema}
    
    # Проверяем, есть ли новые колонки
    new_columns_to_add = []
    for col_name, col_type in new_cols.items():
        if col_name not in existing_cols:
            new_columns_to_add.append((col_name, col_type))
        elif existing_cols[col_name] != col_type:
            print(f"⚠️ Тип колонки '{col_name}' отличается: существующий={existing_cols[col_name]}, новый={col_type}")
            print(f"⚠️ Используем существующий тип: {existing_cols[col_name]}")
    
    # Добавляем новые колонки если они есть
    if new_columns_to_add:
        with engine.begin() as conn:
            for col_name, col_type in new_columns_to_add:
                sqlalchemy_type = TYPE_MAPPING.get(col_type.lower(), String)
                sql_type = str(sqlalchemy_type).upper()
                try:
                    conn.execute(text(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {sql_type}"))
                    print(f"Добавлена новая колонка '{col_name}' типа {col_type} в таблицу '{table_name}'")
                except Exception as e:
                    print(f"Ошибка при добавлении колонки '{col_name}': {str(e)}")
    
    # Создаем объект Table для существующей таблицы
    columns = [Column('id', Integer, primary_key=True, autoincrement=True)]
    
    # Используем обновленную схему (объединение существующей и новой)
    for col_name in set(list(existing_cols.keys()) + list(new_cols.keys())):
        if col_name != 'id':
            # Используем новый тип если он есть, иначе существующий
            col_type = new_cols.get(col_name) or existing_cols.get(col_name)
            sqlalchemy_type = TYPE_MAPPING.get(col_type.lower(), String)
            columns.append(Column(col_name, sqlalchemy_type))
    
    return Table(table_name, metadata, *columns, extend_existing=True)

def infer_values_to_types(columns_schema: List[Dict], rows: List[List[Any]]) -> List[List[Any]]:
    """Приведение типов значений в соответствии со схемой"""
    typed_rows = []
    
    for row in rows:
        typed_row = []
        for i, value in enumerate(row):
            if i >= len(columns_schema):
                # Если колонок больше чем в схеме, используем строковый тип
                col_type = "string"
            else:
                col_type = columns_schema[i]['type']
            
            if value is None:
                typed_row.append(None)
            elif col_type in ['integer', 'bigint']:
                try:
                    typed_row.append(int(value))
                except (ValueError, TypeError):
                    typed_row.append(value)  # Оставляем как есть, будет ошибка при вставке
            elif col_type in ['float', 'double']:
                try:
                    typed_row.append(float(value))
                except (ValueError, TypeError):
                    typed_row.append(value)
            elif col_type == 'boolean':
                if isinstance(value, bool):
                    typed_row.append(value)
                elif isinstance(value, str):
                    typed_row.append(value.lower() in ['true', '1', 'yes', 't'])
                elif isinstance(value, int):
                    typed_row.append(bool(value))
                else:
                    typed_row.append(value)
            else:  # string/text
                typed_row.append(str(value) if value is not None else None)
        
        typed_rows.append(typed_row)
    
    return typed_rows

def check_duplicates(table: Table, rows_to_insert: List[Dict], key_columns: List[str] = None) -> List[Dict]:
    """Проверка на дубликаты перед вставкой"""
    if not rows_to_insert:
        return rows_to_insert
    
    inspector = inspect(engine)
    existing_columns = [col['name'] for col in inspector.get_columns(table.name) if col['name'] != 'id']
    
    # Если не указаны ключевые колонки, используем все колонки кроме id
    if not key_columns:
        key_columns = existing_columns
    
    # Проверяем только те колонки, которые существуют
    valid_key_columns = [col for col in key_columns if col in existing_columns]
    
    if not valid_key_columns:
        # Если нет валидных ключевых колонок, вставляем все строки
        return rows_to_insert
    
    # Получаем существующие данные
    with engine.connect() as conn:
        # Строим запрос для получения существующих комбинаций значений
        select_columns = ", ".join(valid_key_columns)
        query = text(f"SELECT {select_columns} FROM {table.name}")
        result = conn.execute(query)
        existing_combinations = set()
        
        for row in result:
            # Создаем ключ из значений ключевых колонок
            key = tuple(row[col] for col in valid_key_columns)
            existing_combinations.add(key)
    
    # Фильтруем новые строки
    new_rows = []
    for row_dict in rows_to_insert:
        # Создаем ключ для текущей строки
        row_key = tuple(row_dict.get(col) for col in valid_key_columns)
        
        # Если такой комбинации нет в существующих данных - добавляем
        if row_key not in existing_combinations:
            new_rows.append(row_dict)
        else:
            print(f"Пропущен дубликат: {row_dict}")
    
    return new_rows

consumer = KafkaConsumer(
    "tables_topic",
    bootstrap_servers=["localhost:9092"],
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    group_id="sqlalchemy_consumer_group_v2",
    auto_offset_reset="earliest",
    enable_auto_commit=True
)

print("Консюмер стартовал")

for msg in consumer:
    try:
        data = msg.value
        table_name = data["table"]
        columns_schema = data["columns"]
        rows = data["rows"]
        
        print(f"\n{'='*50}")
        print(f"Обработка таблицы '{table_name}'")
        print(f"Колонок: {len(columns_schema)}, Строк: {len(rows)}")
        
        # Создаем или обновляем таблицу
        table = create_or_update_table(table_name, columns_schema)
        
        # Приводим типы значений
        typed_rows = infer_values_to_types(columns_schema, rows)
        
        # Подготавливаем данные для вставки
        column_names = [col['name'] for col in columns_schema]
        rows_to_insert = [
            dict(zip(column_names, row)) for row in typed_rows
        ]
        
        # Проверяем на дубликаты (по всем колонкам кроме id)
        unique_rows = check_duplicates(table, rows_to_insert)
        
        if not unique_rows:
            print("Все строки уже существуют в таблице, пропускаем вставку")
            continue
        
        # Вставляем только уникальные данные
        with engine.begin() as conn:
            result = conn.execute(
                table.insert(),
                unique_rows
            )
            print(f"Вставлено {result.rowcount} новых строк в '{table_name}'")
        
    except IntegrityError as e:
        print(f"Ошибка целостности данных в '{table_name}': {str(e)}")
        traceback.print_exc()
        continue
        
    except Exception as e:
        print(f"Неожиданная ошибка: {str(e)}")
        traceback.print_exc()
        continue