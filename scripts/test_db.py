import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()


def verify_dwh_connection():
    user = os.getenv("POSTGRES_USER", "dwh_admin")
    password = os.getenv("POSTGRES_PASSWORD", "dwh_secret_2026")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "vn_stock_dwh")

    db_url = f"postgresql+psycopg2://{user}:{password}@localhost:{port}/{db}"
    engine = create_engine(db_url)

    query = text("""
        SELECT table_name, column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = 'dwh'
        ORDER BY table_name, ordinal_position;
    """)

    with engine.connect() as conn:
        rows = conn.execute(query).fetchall()
        print(f"Connected to PostgreSQL successfully. Found {len(rows)} columns in schema 'dwh':")
        
        current_table = None
        for table, col, dtype in rows:
            if table != current_table:
                current_table = table
                print(f"\nTable: dwh.{table}")
            print(f"  - {col} ({dtype})")


if __name__ == "__main__":
    verify_dwh_connection()