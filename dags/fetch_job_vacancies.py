from datetime import datetime, timedelta
import pandas as pd
from airflow.hooks.base import BaseHook
from airflow.sdk import DAG, task


MYSQL_CONN_ID = "mysql-connection"
CLICKHOUSE_CONN_ID = "clickhouse-connection"
CLICKHOUSE_TABLE = "raw_job_vacancies"
DEFAULT_DATE = datetime(1970, 1, 1)

with DAG(
    "fetch_job_vacancies",
    default_args={
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="Fetch job vacancies from MySQL and load them into ClickHouse",
    schedule="0 1 * * *",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["job_vacancies"],
) as dag:
    @task
    def fetch_data() -> list[dict]:
        # pyrefly: ignore [missing-import]
        from airflow.providers.mysql.hooks.mysql import MySqlHook

        hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        query = """
            SELECT *
            FROM xerp.job_vacancies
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
        data_df["close_date"] = data_df["close_date"].fillna(DEFAULT_DATE)
        data_df["salary"] = data_df["salary"].fillna(0)
        data_df["dept_div"] = data_df["dept_div"].fillna("")
        data_df["department_id"] = data_df["department_id"].fillna(0)
        data_df["minimum_education"] = data_df["minimum_education"].fillna("")
        data_df["years_of_experience"] = data_df["years_of_experience"].fillna("")
        data_df["location"] = data_df["location"].fillna("")
        data_df["published_by"] = data_df["published_by"].fillna("")
        data_df["deleted_at"] = data_df["deleted_at"].fillna(DEFAULT_DATE)
            
        return transform_enum(data_df)

    def transform_enum(data: pd.DataFrame) -> pd.DataFrame:
        status_mapping = {
            0: "inactive",
            1: "active",
        }
        data["status"] = data["status"].map(status_mapping).fillna("inactive")

        contract_type = {
            1: "internship",
            2: "full-time",
            3: "part-time",
            4: "freelance",
            5: "contract"
        }
        data["contract_type"] = data["contract_type"].map(contract_type).fillna("")

        working_type = {
            1: "WFO",
            2: "remote"
        }
        data["working_type"] = data["working_type"].map(working_type).fillna("")
        
        return data
    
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
