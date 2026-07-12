from datetime import datetime, timedelta
import pandas as pd
from airflow.hooks.base import BaseHook
from airflow.sdk import DAG, task


MYSQL_CONN_ID = "mysql-connection"
CLICKHOUSE_CONN_ID = "clickhouse-connection"
CLICKHOUSE_TABLE = "raw_product_categories"
DEFAULT_DATE = datetime(1970, 1, 1)

with DAG(
    "fetch_product_categories",
    default_args={
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="Fetch product categories from MySQL and load them into ClickHouse",
    schedule="0 1 * * *",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["product_categories"],
) as dag:
    @task
    def fetch_data() -> list[dict]:
        
        # pyrefly: ignore [missing-import]
        from airflow.providers.mysql.hooks.mysql import MySqlHook

        hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        query = """
            SELECT *
            FROM xerp.product_categories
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
            print("No product categories found for the previous day")
            return []

        return [dict(zip(columns, row)) for row in rows]

    @task
    def transform_data(product_categories: list[dict]) -> pd.DataFrame:
        if not product_categories:
            print("No product categories to transform")
            return pd.DataFrame()
        
        product_categories_df = pd.DataFrame(product_categories)
        product_categories_df["desc"] = product_categories_df["desc"].fillna("")
        product_categories_df["deleted_at"] = product_categories_df["deleted_at"].fillna(DEFAULT_DATE)
            
        return product_categories_df

    @task
    def insert_into_clickhouse(product_categories: pd.DataFrame) -> None:
        if product_categories.empty:
            print("No product categories to insert into ClickHouse")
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

        columns = list(product_categories.columns)
        values = [row.tolist() for _, row in product_categories.iterrows()]

        client.insert(CLICKHOUSE_TABLE, values, column_names=columns)

    insert_into_clickhouse(transform_data(fetch_data()))
