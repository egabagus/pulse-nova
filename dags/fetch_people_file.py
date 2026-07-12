from datetime import datetime, timedelta
import io
import pandas as pd
from airflow.hooks.base import BaseHook
from airflow.sdk import DAG, task


S3_CONN_ID = "s3-connection"
CLICKHOUSE_CONN_ID = "clickhouse-connection"
CLICKHOUSE_TABLE = "raw_peoples"
DEFAULT_DATE = datetime(1970, 1, 1)

with DAG(
    "fetch_people_file",
    default_args={
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="Fetch people from S3 file and load them into ClickHouse",
    schedule="0 1 * * *",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["peoples"],
) as dag:

    @task
    def fetch_data() -> str:
        # pyrefly: ignore [missing-import]
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        s3_hook = S3Hook(aws_conn_id=S3_CONN_ID)
        file_content = s3_hook.read_key(key="people-1000.csv", bucket_name="rawdata")
        return file_content

    @task
    def transform_data(content: str) -> pd.DataFrame:
        if not content:
            print("No content to transform")
            return pd.DataFrame()

        df = pd.read_csv(io.StringIO(content))

        # Rename columns to match ClickHouse schema
        rename_map = {
            "User Id": "id",
            "First Name": "first_name",
            "Last Name": "last_name",
            "Sex": "sex",
            "Email": "email",
            "Phone": "phone",
            "Date of birth": "date_of_birth",
            "Job Title": "job_title",
        }
        df = df.rename(columns=rename_map)

        # Drop index column if present
        if "Index" in df.columns:
            df = df.drop(columns=["Index"])

        # Add audit columns as strings to prevent pandas Timestamp serialization errors
        now = datetime.now()
        df["created_at"] = now
        df["updated_at"] = now
        df["deleted_at"] = DEFAULT_DATE

        # Fill potential NaNs and format date_of_birth as YYYY-MM-DD string
        df["first_name"] = df["first_name"].fillna("")
        df["last_name"] = df["last_name"].fillna("")
        df["sex"] = df["sex"].fillna("")
        df["email"] = df["email"].fillna("")
        df["phone"] = df["phone"].fillna("")
        df["date_of_birth"] = (
            pd.to_datetime(df["date_of_birth"], errors="coerce")
            .dt.date
        )
        df["date_of_birth"] = df["date_of_birth"].fillna(pd.Timestamp("1970-01-01").date())
        df["job_title"] = df["job_title"].fillna("")

        return df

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

        # No extra formatting is required as pandas Timestamp/datetime columns
        # are mapped cleanly to ClickHouse Date and DateTime formats when using list of lists.

        values = [row.tolist() for _, row in data.iterrows()]

        client.insert(CLICKHOUSE_TABLE, values, column_names=columns)

    insert_into_clickhouse(transform_data(fetch_data()))
