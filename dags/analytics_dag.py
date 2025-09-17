# type: ignore
from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import pandas as pd
from datetime import date

default_args = {
    "owner": "avishka",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="ecommerce_analytics_dag",
    default_args=default_args,
    description="Transform staging data into analytics tables with full profit metrics",
    start_date=datetime(2025, 9, 15),
    schedule="@daily",
    catchup=False,
) as dag:

    @task
    def transform_and_load():
        pg_hook = PostgresHook(postgres_conn_id="ecommerce_postgres")
        engine = pg_hook.get_sqlalchemy_engine()

         
        # Load reference tables
         
        products = pd.read_sql(
            "SELECT id AS product_id, name AS product_name, category FROM stg_products", engine
        )
        users = pd.read_sql(
            "SELECT id AS user_id, country FROM stg_users", engine
        )

         
        # Process transactions in chunks
         
        chunksize = 100_000
        transactions_iter = pd.read_sql(
            "SELECT * FROM stg_transactions WHERE status='completed'",
            engine,
            chunksize=chunksize
        )

        all_chunks = []
        for chunk in transactions_iter:
            # Merge with products and users
            chunk = chunk.merge(products, on="product_id", how="left")
            chunk = chunk.merge(users, on="user_id", how="left")

            # Revenue, profit, profit margin, day
            chunk["revenue"] = chunk["quantity"] * chunk["price"]
            chunk["profit"] = chunk["total_amount"] - chunk["total_cost"]
            chunk["profit_margin"] = chunk.apply(
                lambda row: (row["profit"] / row["total_amount"] * 100) if row["total_amount"] else 0,
                axis=1
            )
            chunk["day"] = pd.to_datetime(chunk["created_at"]).dt.date

            all_chunks.append(chunk)

        merged = pd.concat(all_chunks, ignore_index=True) #combine all batches back into one DataFrame
        merged["day"] = date.today()
        # -------------------------
        # Daily revenue, cost, profit, profit margin per category
        # -------------------------
        daily_category = (
            merged.groupby(["category", "day"])
            .agg(
                total_revenue=("revenue", "sum"),
                total_cost=("total_cost", "sum"),
                total_profit=("profit", "sum")
            )
            .reset_index()
        )
        daily_category["profit_margin"] = (
            daily_category["total_profit"] / daily_category["total_revenue"] * 100
        ).fillna(0)

        # -------------------------
        # Total revenue, cost, profit, units, profit margin per product per category
        # -------------------------
        product_category = (
            merged.groupby(["category", "product_id", "product_name"])
            .agg(
                total_revenue=("revenue", "sum"),
                total_cost=("total_cost", "sum"),
                total_profit=("profit", "sum"),
                total_units=("quantity", "sum")
            )
            .reset_index()
        )
        product_category["profit_margin"] = (
            product_category["total_profit"] / product_category["total_revenue"] * 100
        ).fillna(0)

        # -------------------------
        # Top 5 products per category by revenue
        # -------------------------
        top_products_per_category = (
            product_category.sort_values(
                ["category", "total_revenue"], ascending=[True, False]
            )
            .groupby("category")
            .head(5)
            .reset_index(drop=True)
        )

        # -------------------------
        # Top 5 countries per top product per category
        # -------------------------
        country_agg = (
            merged.groupby(["category", "product_id", "product_name", "country"])
            .agg(
                total_revenue=("revenue", "sum"),
                total_cost=("total_cost", "sum"),
                total_profit=("profit", "sum")
            )
            .reset_index()
        )
        country_agg["profit_margin"] = (
            country_agg["total_profit"] / country_agg["total_revenue"] * 100
        ).fillna(0)

        top_countries_df = (
            country_agg.sort_values(
                ["category", "product_id", "total_revenue"], ascending=[True, True, False]
            )
            .groupby(["category", "product_id"])
            .head(5)
            .reset_index(drop=True)
        )

        # -------------------------
        # Overall daily metrics
        # -------------------------
        overall_daily_metrics = (
            merged.groupby("day")
            .agg(
                total_revenue=("revenue", "sum"),
                total_cost=("total_cost", "sum"),
                total_profit=("profit", "sum")
            )
            .reset_index()
        )
        overall_daily_metrics["profit_margin"] = (
            overall_daily_metrics["total_profit"] / overall_daily_metrics["total_revenue"] * 100
        ).fillna(0)

        # -------------------------
        # Write all tables to Postgres
        # -------------------------
        def write_table(df, table_name):
            df.to_sql(
                table_name,
                engine,
                if_exists="replace",
                index=False,
                method="multi",
                chunksize=5000
            )

        write_table(daily_category, "analytics_daily_category")
        write_table(product_category, "analytics_product_category")
        write_table(top_products_per_category, "analytics_top_products")
        write_table(top_countries_df, "analytics_top_countries_per_product")
        write_table(overall_daily_metrics, "analytics_overall_daily_metrics")

    transform_and_load()
