# type: ignore
from airflow import DAG
from airflow.decorators import task
from datetime import datetime, timedelta
import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
import io
import pyarrow.parquet as pq
import pyarrow as pa

default_args = {
    "owner": "avishka",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="ecommerce_staging_etl_parquet_chunked_dag",
    default_args=default_args,
    description="Load raw data into staging tables using Parquet with chunks",
    start_date=datetime(2025, 9, 12),
    schedule=None,
    catchup=False,
) as dag:

    
    # Extraction tasks
     
    @task
    def extract_products():
        return "/usr/local/airflow/include/products.csv"

    @task
    def extract_transactions():
        return "/usr/local/airflow/include/transactions.csv"

    @task
    def extract_users():
        return "/usr/local/airflow/include/users.csv"

   
    # Transform Products
     
    @task
    def transform_stg_products(products_path):
        df = pd.read_csv(
            products_path,
            dtype={
                "price": "float64",
                "cost": "float64",
                "profit_margin": "float64",
                "stock": "int32"
            }
        )
        df.dropna(inplace=True)
        df.drop_duplicates(inplace=True)
        df = df[df["price"] >= df["cost"]]
        df["category"] = df["category"].str.strip().str.title()
        output_path = "/tmp/transformed_products.parquet"
        df.to_parquet(output_path, index=False)
        print(f"[Products] Final rows: {len(df)}")
        return output_path

     
    # Transform Users
     
    @task
    def transform_stg_users(users_path):
        df = pd.read_csv(users_path)
        df.dropna(inplace=True)
        df.drop_duplicates(inplace=True)
        df["email"] = df["email"].str.lower()
        df = df[df["email"].str.match(r"^[^@]+@[^@]+\.[^@]+$")]
        df["name"] = df["name"].str.title().str.strip()
        df["signup_date"] = pd.to_datetime(df["signup_date"])
        output_path = "/tmp/transformed_users.parquet"
        df.to_parquet(output_path, index=False)
        print(f"[Users] Final rows: {len(df)}")
        return output_path

    
    # Transform Transactions (chunked)
    
    @task
    def transform_stg_transactions(transactions_path, users_path, products_path, chunk_size=100000):
        users_df = pd.read_parquet(users_path)
        products_df = pd.read_parquet(products_path)

        output_path = "/tmp/transformed_transactions.parquet"
        parquet_writer = None

        for i, chunk in enumerate(pd.read_csv(transactions_path, chunksize=chunk_size,
                                              dtype={"quantity": "int32", "price": "float64", "cost": "float64"}), 1):
            chunk.dropna(inplace=True)
            chunk.drop_duplicates(inplace=True)
            chunk = chunk[chunk["user_id"].isin(users_df["id"])]
            chunk = chunk[chunk["product_id"].isin(products_df["id"])]
            chunk = chunk[chunk["quantity"] > 0]
            chunk["created_at"] = pd.to_datetime(chunk["created_at"])
            chunk["updated_at"] = pd.to_datetime(chunk["updated_at"])
            chunk["total_amount"] = chunk["quantity"] * chunk["price"]
            chunk["total_cost"] = chunk["quantity"] * chunk["cost"]
            chunk["profit"] = chunk["total_amount"] - chunk["total_cost"]
            chunk["created_date"] = chunk["created_at"].dt.date
            chunk = chunk[chunk["status"] == "completed"]

            if not chunk.empty:
                table = pa.Table.from_pandas(chunk)
                if parquet_writer is None:
                    parquet_writer = pq.ParquetWriter(output_path, table.schema)
                parquet_writer.write_table(table)

            print(f"[Transactions] Processed chunk {i}, rows: {len(chunk)}")

        if parquet_writer is not None:
            parquet_writer.close()

        print(f"[Transactions] Chunked processing completed. Output: {output_path}")
        return output_path

    
    # Load task
     
    @task
    def load_stg(products_path, transactions_path, users_path):
        hook = PostgresHook(postgres_conn_id="ecommerce_postgres")
        conn = hook.get_conn() #open a connection to the database
        cursor = conn.cursor() #send SQL commands to Postgres

        #dictionary mapping each staging table name to its Parquet file path
        tables = {
            "stg_products": products_path,
            "stg_transactions": transactions_path,
            "stg_users": users_path
        }

        for table, path in tables.items():
            df = pd.read_parquet(path) #reads the Parquet file into a Pandas DataFrame
            csv_buffer = io.StringIO() #in-memory CSV file
            df.to_csv(csv_buffer, index=False)
            csv_buffer.seek(0)
            cursor.execute(f"TRUNCATE TABLE {table}")
            cursor.copy_expert(f"COPY {table} FROM STDIN WITH CSV HEADER", csv_buffer) #bulk insert data from the CSV buffer into the table
            print(f"[Load] Loaded data into {table}")

        conn.commit()
        cursor.close()

     
    # DAG dependencies
    
    products_path = extract_products()
    users_path = extract_users()
    transactions_path = extract_transactions()

    transformed_products = transform_stg_products(products_path)
    transformed_users = transform_stg_users(users_path)
    transformed_transactions = transform_stg_transactions(transactions_path, transformed_users, transformed_products)

    load_stg(transformed_products, transformed_transactions, transformed_users)
