from datetime import datetime, timedelta
import io
import pandas as pd
from airflow.hooks.base import BaseHook
from airflow.sdk import DAG, task

S3_CONN_ID = "s3-connection"
CLICKHOUSE_CONN_ID = "clickhouse-connection"
CLICKHOUSE_TABLE = "raw_nvidia_sales"
DEFAULT_DATE = datetime(1970, 1, 1)

with DAG(
    "fetch_nvidia_gpu_sales",
    default_args={
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="Fetch NVIDIA GPU sales from S3 file and load them into ClickHouse",
    schedule="0 1 * * *",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["nvidia_sales"],
) as dag:

    @task
    def fetch_data() -> str:
        # pyrefly: ignore [missing-import]
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        s3_hook = S3Hook(aws_conn_id=S3_CONN_ID)
        file_content = s3_hook.read_key(key="nvidia_gpu_sales_synthetic_2026.csv", bucket_name="rawdata")
        return file_content

    @task
    def transform_data(content: str) -> pd.DataFrame:
        if not content:
            print("No content to transform")
            return pd.DataFrame()

        df = pd.read_csv(io.StringIO(content))

        # Rename sale_id to id to match ClickHouse schema
        df = df.rename(columns={"sale_id": "id"})

        # Add audit columns
        now = datetime.now()
        df["created_at"] = now
        df["updated_at"] = now
        df["deleted_at"] = DEFAULT_DATE

        # Fill potential NaNs for LowCardinality(String) and String columns
        df["gpu_model"] = df["gpu_model"].fillna("")
        df["gpu_family"] = df["gpu_family"].fillna("")
        df["launch_year"] = df["launch_year"].astype(str).fillna("")
        df["region"] = df["region"].fillna("")
        df["sales_channel"] = df["sales_channel"].fillna("")
        df["customer_segment"] = df["customer_segment"].fillna("")
        df["stock_status"] = df["stock_status"].fillna("")
        df["customer_satisfaction_score"] = df["customer_satisfaction_score"].astype(str).fillna("")
        df["bundle_addon"] = df["bundle_addon"].fillna("")

        # Handle numeric / decimal columns
        df["units_sold"] = df["units_sold"].fillna(0).astype(int)
        df["msrp_usd"] = df["msrp_usd"].fillna(0).astype(int)
        df["avg_street_price_usd"] = df["avg_street_price_usd"].fillna(0.0).astype(float)
        df["price_premium_pct"] = df["price_premium_pct"].fillna(0.0).astype(float)
        df["warranty_months"] = df["warranty_months"].fillna(0).astype(int)
        df["revenue_usd"] = df["revenue_usd"].fillna(0.0).astype(float)

        # Parse date and handle missing/coerce properly
        df["sale_date"] = (
            pd.to_datetime(df["sale_date"], errors="coerce")
            .dt.date
        )
        df["sale_date"] = df["sale_date"].fillna(pd.Timestamp("1970-01-01").date())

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
        values = [row.tolist() for _, row in data.iterrows()]

        client.insert(CLICKHOUSE_TABLE, values, column_names=columns)

    insert_into_clickhouse(transform_data(fetch_data()))
