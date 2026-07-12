from datetime import datetime, timedelta
import pandas as pd
from airflow.hooks.base import BaseHook
from airflow.sdk import DAG, task


MYSQL_CONN_ID = "mysql-connection"
CLICKHOUSE_CONN_ID = "clickhouse-connection"
CLICKHOUSE_TABLE = "raw_products"
DEFAULT_DATE = datetime(1970, 1, 1)

with DAG(
    "fetch_products",
    default_args={
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="Fetch products from MySQL and load them into ClickHouse",
    schedule="0 1 * * *",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["products"],
) as dag:
    @task
    def fetch_products() -> list[dict]:
        # pyrefly: ignore [missing-import]
        from airflow.providers.mysql.hooks.mysql import MySqlHook

        hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        query = """
            SELECT *
            FROM xerp.products
            WHERE DATE(updated_at) = CURDATE() - INTERVAL 1 DAY
        """

        connection = hook.get_conn()
        cursor = connection.cursor()
        cursor.execute(query)

        columns = [column[0] for column in cursor.description]
        rows = cursor.fetchall()

        cursor.close()
        connection.close()

        if not rows:
            print("No products found for the previous day")
            return []

        return [dict(zip(columns, row)) for row in rows]

    @task
    def transform_products(products: list[dict]) -> pd.DataFrame:
        if not products:
            print("No products to transform")
            return pd.DataFrame()
        
        products_df = pd.DataFrame(products)
        products_df["thumbnail"] = products_df["thumbnail"].fillna("")
        products_df["deleted_at"] = products_df["deleted_at"].fillna(DEFAULT_DATE)
            
        return products_df

    @task
    def insert_into_clickhouse(products: pd.DataFrame) -> None:
        if products.empty:
            print("No products to insert into ClickHouse")
            return

        # pyrefly: ignore [missing-import]
        import clickhouse_connect

        clickhouse_conn = BaseHook.get_connection(CLICKHOUSE_CONN_ID)
        client = clickhouse_connect.get_client(
            host=clickhouse_conn.host,
            port=clickhouse_conn.port or 8123,
            username=clickhouse_conn.login or "default",
            password=clickhouse_conn.password or "",
            database=clickhouse_conn.schema or "default",
        )

        columns = list(products.columns)
        values = [row.tolist() for _, row in products.iterrows()]

        client.insert(CLICKHOUSE_TABLE, values, column_names=columns)

    insert_into_clickhouse(transform_products(fetch_products()))
