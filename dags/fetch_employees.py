from datetime import datetime, timedelta
import pandas as pd
from airflow.hooks.base import BaseHook
from airflow.sdk import DAG, task


MYSQL_CONN_ID = "mysql-connection"
CLICKHOUSE_CONN_ID = "clickhouse-connection"
CLICKHOUSE_TABLE = "raw_employees"
DEFAULT_DATE = datetime(1970, 1, 1)

with DAG(
    "fetch_employees",
    default_args={
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="Fetch employees from MySQL and load them into ClickHouse",
    schedule="0 1 * * *",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["employees"],
) as dag:
    @task
    def fetch_data() -> list[dict]:
        # pyrefly: ignore [missing-import]
        from airflow.providers.mysql.hooks.mysql import MySqlHook

        hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        query = """
            SELECT *
            FROM xerp.employees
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
    def transform_data(employees: list[dict]) -> pd.DataFrame:
        if not employees:
            print("No employees to transform")
            return pd.DataFrame()

        employees_df = pd.DataFrame(employees)
        employees_df["religion"] = employees_df["religion"].fillna(-1).astype(int)
        employees_df["marriage_status"] = employees_df["marriage_status"].fillna(-1).astype(int)
        employees_df["phone"] = employees_df["phone"].fillna("")
        employees_df["email"] = employees_df["email"].fillna("")
        employees_df["emergency_phone"] = employees_df["emergency_phone"].fillna("")
        employees_df["start_working"] = employees_df["start_working"].fillna(DEFAULT_DATE)
        employees_df["photo"] = employees_df["photo"].fillna("")
        employees_df["deleted_at"] = employees_df["deleted_at"].fillna(DEFAULT_DATE)
        
        employees_df = transform_enum(employees_df)
            
        return employees_df

    def transform_enum(data: pd.DataFrame) -> pd.DataFrame:
        religion_mapping = {
            0: "islam",
            1: "kristen",
            2: "katolik",
            3: "hindu",
            4: "budha",
            5: "konghuchu",
            6: "lainnya"
        }
        data["religion"] = data["religion"].map(religion_mapping).fillna("lainnya")

        marriage_status_mapping = {
            0: "belum_kawin",
            1: "kawin"
        }
        data["marriage_status"] = data["marriage_status"].map(marriage_status_mapping).fillna("belum_kawin")

        gender_mapping = {
            0: "laki-laki",
            1: "perempuan"
        }
        data["gender"] = data["gender"].map(gender_mapping).fillna("laki-laki")
        return data

    @task
    def insert_into_clickhouse(employees: pd.DataFrame) -> None:
        if employees.empty:
            print("No employees to insert into ClickHouse")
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

        columns = list(employees.columns)
        values = [row.tolist() for _, row in employees.iterrows()]

        client.insert(CLICKHOUSE_TABLE, values, column_names=columns)

    insert_into_clickhouse(transform_data(fetch_data()))
