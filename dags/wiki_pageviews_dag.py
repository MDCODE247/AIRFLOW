from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.exceptions import AirflowFailException, AirflowSkipException

from datetime import datetime, timedelta
import requests
import gzip
import shutil
import csv
import sqlite3
import os

# -------------------------
# CONFIGURATION
# -------------------------
URL = "https://dumps.wikimedia.org/other/pageviews/2025/2025-12/pageviews-20251210-160000.gz"

RAW_FILE = "/opt/airflow/data/raw/pageviews.gz"
EXTRACTED_FILE = "/opt/airflow/data/extracted/pageviews.txt"
PROCESSED_FILE = "/opt/airflow/data/processed/company_pageviews.csv"
DB_FILE = "/opt/airflow/data/pageviews.db"

COMPANIES = [
    "Amazon",
    "Apple_Inc.",
    "Facebook",
    "Google",
    "Microsoft"
]

default_args = {
    "owner": "data_engineer",
    "retries": 2,
    "retry_delay": timedelta(minutes=2)
}

# -------------------------
# TASK FUNCTIONS
# -------------------------
def download_pageviews():
    os.makedirs("/opt/airflow/data/raw", exist_ok=True)

    response = None
    try:
        response = requests.get(URL, stream=True, timeout=30)
        response.raise_for_status()
    except requests.exceptions.HTTPError as e:
        if e.response.status_code == 404:
            print(f"File not found: {URL}. Skipping this run.")
            raise AirflowSkipException(f"File not found: {URL}")
        else:
            raise AirflowFailException(f"HTTP error: {e}")
    except requests.exceptions.RequestException as e:
        raise AirflowFailException(f"Failed to download file: {e}")

    with open(RAW_FILE, "wb") as f:
        for chunk in response.iter_content(chunk_size=1024):
            f.write(chunk)


def extract_pageviews():
    os.makedirs("/opt/airflow/data/extracted", exist_ok=True)
    with gzip.open(RAW_FILE, "rb") as f_in:
        with open(EXTRACTED_FILE, "wb") as f_out:
            shutil.copyfileobj(f_in, f_out)


def filter_companies():
    os.makedirs("/opt/airflow/data/processed", exist_ok=True)
    with open(EXTRACTED_FILE, "r") as infile, \
         open(PROCESSED_FILE, "w", newline="") as outfile:

        writer = csv.writer(outfile)
        writer.writerow(["language", "page", "views", "hour"])

        for line in infile:
            parts = line.split()
            if len(parts) < 4:
                continue

            language, page, views, hour = parts
            if page in COMPANIES:
                writer.writerow([language, page, int(views), hour])


def load_to_database():
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS pageviews (
            language TEXT,
            page TEXT,
            views INTEGER,
            hour TEXT
        )
    """)

    cursor.execute("DELETE FROM pageviews")  # Idempotent load

    with open(PROCESSED_FILE, "r") as f:
        next(f)
        for row in csv.reader(f):
            cursor.execute(
                "INSERT INTO pageviews VALUES (?, ?, ?, ?)", row
            )

    conn.commit()
    conn.close()


def analyze_results():
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()

    cursor.execute("""
        SELECT page, SUM(views) AS total_views
        FROM pageviews
        GROUP BY page
        ORDER BY total_views DESC
        LIMIT 1
    """)

    result = cursor.fetchone()
    if result:
        print(f"Highest viewed company page: {result[0]} with {result[1]} views")
    else:
        print("No data available to analyze.")

    conn.close()


# -------------------------
# DAG DEFINITION
# -------------------------
with DAG(
    dag_id="launchsentiment_wiki_pipeline",
    start_date=datetime(2025, 12, 10),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["wikipedia", "sentiment"]
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    download = PythonOperator(
        task_id="download_pageviews",
        python_callable=download_pageviews
    )

    extract = PythonOperator(
        task_id="extract_pageviews",
        python_callable=extract_pageviews
    )

    filter_data = PythonOperator(
        task_id="filter_companies",
        python_callable=filter_companies
    )

    load_db = PythonOperator(
        task_id="load_to_database",
        python_callable=load_to_database
    )

    analyze = PythonOperator(
        task_id="analyze_results",
        python_callable=analyze_results
    )

    # DAG dependencies
    start >> download >> extract >> filter_data >> load_db >> analyze >> end
