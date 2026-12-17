import csv
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

DATA_DIR = Path(__file__).resolve().parent / "data" / "solar_fan_in"
READINGS_FILE = DATA_DIR / "readings.csv"
REPORT_FILE = DATA_DIR / "daily_report.txt"


def generate_readings():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    readings = [
        {"inverter": "A", "kwh": 18.4},
        {"inverter": "B", "kwh": 21.7},
        {"inverter": "C", "kwh": 19.2},
        {"inverter": "D", "kwh": 22.1},
    ]

    with READINGS_FILE.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=["inverter", "kwh"])
        writer.writeheader()
        writer.writerows(readings)

    print(f"Wrote {len(readings)} inverter readings to {READINGS_FILE}")
    return str(READINGS_FILE)


def validate_readings(ti):
    readings_file = ti.xcom_pull(task_ids="generate_readings")
    with Path(readings_file).open(newline="", encoding="utf-8") as file:
        readings = list(csv.DictReader(file))

    if not readings or any(float(row["kwh"]) < 0 for row in readings):
        raise ValueError("Readings must contain non-negative kWh values")

    return readings_file


def calculate_average_output(ti):
    readings_file = ti.xcom_pull(task_ids="validate_readings")
    with Path(readings_file).open(newline="", encoding="utf-8") as file:
        values = [float(row["kwh"]) for row in csv.DictReader(file)]

    average = round(sum(values) / len(values), 2)
    print(f"Average inverter output: {average} kWh")
    return average


def find_peak_output(ti):
    readings_file = ti.xcom_pull(task_ids="validate_readings")
    with Path(readings_file).open(newline="", encoding="utf-8") as file:
        values = [float(row["kwh"]) for row in csv.DictReader(file)]

    peak = max(values)
    print(f"Peak inverter output: {peak} kWh")
    return peak


def write_daily_report(ti):
    average = ti.xcom_pull(task_ids="calculate_average_output")
    peak = ti.xcom_pull(task_ids="find_peak_output")
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    report = (
        f"Average inverter output: {average if average is not None else 'unavailable'} kWh\n"
        f"Peak inverter output: {peak if peak is not None else 'unavailable'} kWh\n"
    )
    REPORT_FILE.write_text(report, encoding="utf-8")
    print(f"Wrote fan-in report to {REPORT_FILE}")


with DAG(
    dag_id="karachi_solar_fan_out_fan_in",
    description="Validate solar inverter readings, compute parallel metrics, and join a report",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
) as dag:
    create_readings = PythonOperator(
        task_id="generate_readings",
        python_callable=generate_readings,
    )
    validate = PythonOperator(
        task_id="validate_readings",
        python_callable=validate_readings,
    )
    average = PythonOperator(
        task_id="calculate_average_output",
        python_callable=calculate_average_output,
    )
    peak = PythonOperator(
        task_id="find_peak_output",
        python_callable=find_peak_output,
    )
    report = PythonOperator(
        task_id="write_daily_report",
        python_callable=write_daily_report,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    create_readings >> validate >> [average, peak] >> report
