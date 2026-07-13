from datetime import datetime, timedelta
import pandas as pd
from airflow.hooks.base import BaseHook
from airflow.sdk import DAG, task


MYSQL_CONN_ID = "mysql-connection"
CLICKHOUSE_CONN_ID = "clickhouse-connection"
CLICKHOUSE_TABLE = "raw_detail_purchase_orders"
DEFAULT_DATE = datetime(1970, 1, 1)

with DAG(
    "fetch_detail_purchase_orders",
    default_args={
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="Fetch detail purchase orders from MySQL and load them into ClickHouse",
    schedule="0 2 * * *",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["detail_purchase_orders"],
) as dag:
    @task
    def fetch_data() -> list[dict]:
        # pyrefly: ignore [missing-import]
        from airflow.providers.mysql.hooks.mysql import MySqlHook

        hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        query = """
            SELECT *
            FROM xerp.detail_purchase_orders
            WHERE DATE(updated_at) = CURDATE() - INTERVAL 1 DAY
        """

        connection = hook.get_conn()
        cursor = connection.cursor()
        cursor.execute(query)

        columns = [column[0] for column in cursor.description]
        rows = cursor.fetchall()

        cursor.close()
        connection.close()

        return [dict(zip(columns, row)) for row in rows]

    @task
    def transform_data(data: list[dict]) -> pd.DataFrame:
        if not data:
            print("No data to transform")
            return pd.DataFrame()

        data_df = pd.DataFrame(data)
        data_df["disc_rp"] = data_df["disc_rp"].fillna(0)
        data_df["tax_rp"] = data_df["tax_rp"].fillna(0)
        data_df["deleted_at"] = data_df["deleted_at"].fillna(DEFAULT_DATE)

        return data_df

    @task
    def insert_into_clickhouse(data: pd.DataFrame) -> None:
        if data.empty:
            print("No data to insert into ClickHouse")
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

        columns = list(data.columns)
        values = [row.tolist() for _, row in data.iterrows()]

        client.insert(CLICKHOUSE_TABLE, values, column_names=columns)

    insert_into_clickhouse(transform_data(fetch_data()))
