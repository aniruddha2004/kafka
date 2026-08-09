import psycopg


DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "orders_db",
    "user": "orders_user",
    "password": "orders_password",
}


def get_connection():
    return psycopg.connect(**DB_CONFIG)