from airflow.sdk import DAG, task
from datetime import datetime, timedelta

with DAG(
    "my_first_dag",
    # These args will get passed on to each operator
    # You can override them on a per-task basis during operator initialization
    default_args={
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="A simple tutorial DAG",
    schedule=timedelta(minutes=10),
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["example"],
) as dag:
    @task
    def print_message() -> None:
        print("Hello world from Airflow task")

    print_message()