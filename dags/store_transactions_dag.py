import os
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.ssh.operators.ssh import SSHOperator

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APP_SRC = os.path.join(REPO_ROOT, "dataops_demo", "clean_store_transactions.py")
REMOTE_DIR = "/home/ssh_train/dataops_demo"

SSH_OPTS = "-o StrictHostKeyChecking=no"
SSH_PASS = "{{ conn.spark_client_ssh.password }}"

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 10, 11),
    "retries": 1,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    "store_transactions_pipeline",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
) as dag:

    copy_app = BashOperator(
        task_id="copy_app_to_spark_client",
        bash_command=(
            f"sshpass -p '{SSH_PASS}' ssh {SSH_OPTS} ssh_train@spark_client 'mkdir -p {REMOTE_DIR}' && "
            f"sshpass -p '{SSH_PASS}' scp {SSH_OPTS} {APP_SRC} ssh_train@spark_client:{REMOTE_DIR}/"
        ),
    )

    install_requirements = SSHOperator(
        task_id="install_requirements",
        ssh_conn_id="spark_client_ssh",
        command="python3 -m pip install --user --quiet pandas boto3 sqlalchemy psycopg2-binary",
        cmd_timeout=600,
    )

    run_cleaning = SSHOperator(
        task_id="run_cleaning_app",
        ssh_conn_id="spark_client_ssh",
        command=f"python3 {REMOTE_DIR}/clean_store_transactions.py",
        cmd_timeout=600,
    )

    copy_app >> install_requirements >> run_cleaning