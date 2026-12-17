import csv
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

DAG_DIR = Path(__file__).resolve().parent
DATA_DIR = DAG_DIR / "data" / "scheduled_solar"
READINGS_FILE = DATA_DIR / "inverter_readings.csv"
SUMMARY_DIR = DATA_DIR / "intermediate"
REPORTS_DIR = DATA_DIR / "reports"


def create_sample_readings():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    readings = [
        {"inverter": "A", "kwh": 42.5},
        {"inverter": "B", "kwh": 39.8},
        {"inverter": "C", "kwh": 44.1},
    ]

    with READINGS_FILE.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=["inverter", "kwh"])
        writer.writeheader()
        writer.writerows(readings)

    print(f"Prepared {len(readings)} sample inverter readings")


def calculate_daily_summary(ds):
    with READINGS_FILE.open(newline="", encoding="utf-8") as file:
        readings = list(csv.DictReader(file))

    total = sum(float(reading["kwh"]) for reading in readings)
    average = total / len(readings)
    SUMMARY_DIR.mkdir(parents=True, exist_ok=True)
    summary_file = SUMMARY_DIR / f"solar_summary_{ds}.txt"
    summary_file.write_text(
        f"Logical date: {ds}\n"
        f"Total generation: {total:.1f} kWh\n"
        f"Average inverter generation: {average:.1f} kWh\n",
        encoding="utf-8",
    )
    print(f"Wrote daily summary to {summary_file}")


def verify_daily_report(ds):
    report_file = REPORTS_DIR / f"solar_report_{ds}.txt"
    if not report_file.is_file():
        raise FileNotFoundError(f"Expected scheduled report was not created: {report_file}")

    print(report_file.read_text(encoding="utf-8"))


with DAG(
    dag_id="karachi_solar_scheduled_idempotent",
    description="Create a date-keyed solar report on a daily schedule",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
) as dag:
    prepare_readings = PythonOperator(
        task_id="create_sample_readings",
        python_callable=create_sample_readings,
    )
    summarize = PythonOperator(
        task_id="calculate_daily_summary",
        python_callable=calculate_daily_summary,
    )
    publish = BashOperator(
        task_id="publish_date_keyed_report",
        cwd=str(DAG_DIR),
        bash_command=(
            'mkdir -p data/scheduled_solar/reports && '
            'cp "data/scheduled_solar/intermediate/solar_summary_{{ ds }}.txt" '
            '"data/scheduled_solar/reports/solar_report_{{ ds }}.txt"'
        ),
    )
    verify = PythonOperator(
        task_id="verify_daily_report",
        python_callable=verify_daily_report,
    )

    prepare_readings >> summarize >> publish >> verify
