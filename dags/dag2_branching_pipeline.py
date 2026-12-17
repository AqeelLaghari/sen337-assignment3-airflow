from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import (
    BranchPythonOperator,
    PythonOperator,
)
from airflow.utils.trigger_rule import TriggerRule

MINIMUM_EFFICIENCY = 0.85


def ingest_solar_readings():
    readings = [
        {"inverter": "A", "expected_kwh": 100.0, "actual_kwh": 94.0},
        {"inverter": "B", "expected_kwh": 100.0, "actual_kwh": 91.0},
        {"inverter": "C", "expected_kwh": 100.0, "actual_kwh": 89.0},
        {"inverter": "D", "expected_kwh": 100.0, "actual_kwh": 92.0},
    ]
    print(f"Ingested {len(readings)} inverter readings")
    return readings


def validate_solar_readings(ti):
    readings = ti.xcom_pull(task_ids="ingest_solar_readings")
    if not readings:
        raise ValueError("No solar readings were ingested")

    for reading in readings:
        if reading["expected_kwh"] <= 0 or reading["actual_kwh"] < 0:
            raise ValueError(f"Invalid reading for inverter {reading['inverter']}")

    return readings


def score_generation(ti):
    readings = ti.xcom_pull(task_ids="validate_solar_readings")
    expected_total = sum(item["expected_kwh"] for item in readings)
    actual_total = sum(item["actual_kwh"] for item in readings)
    efficiency = round(actual_total / expected_total, 3)
    print(f"Generation efficiency score: {efficiency}")
    return efficiency


def evaluate_generation(ti):
    score = ti.xcom_pull(task_ids="score_generation")
    evaluation = {
        "score": score,
        "minimum_efficiency": MINIMUM_EFFICIENCY,
        "approved": score >= MINIMUM_EFFICIENCY,
    }
    print(f"Evaluation result: {evaluation}")
    return evaluation


def choose_generation_path(ti):
    evaluation = ti.xcom_pull(task_ids="evaluate_generation")
    if evaluation["approved"]:
        return "promote_daily_summary"
    return "hold_daily_summary"


def promote_daily_summary(ti):
    evaluation = ti.xcom_pull(task_ids="evaluate_generation")
    message = (
        "PROMOTED: solar efficiency "
        f"{evaluation['score']:.1%} met the {evaluation['minimum_efficiency']:.0%} threshold."
    )
    print(message)
    return message


def hold_daily_summary(ti):
    evaluation = ti.xcom_pull(task_ids="evaluate_generation")
    message = (
        "HELD FOR REVIEW: solar efficiency "
        f"{evaluation['score']:.1%} was below the "
        f"{evaluation['minimum_efficiency']:.0%} threshold."
    )
    print(message)
    return message


def finish_pipeline(ti):
    evaluation = ti.xcom_pull(task_ids="evaluate_generation")
    outcome = ti.xcom_pull(task_ids="promote_daily_summary")
    if outcome is None:
        outcome = ti.xcom_pull(task_ids="hold_daily_summary")

    print(f"Pipeline complete with score {evaluation['score']}: {outcome}")


with DAG(
    dag_id="karachi_solar_branching_pipeline",
    description="Score local solar generation and branch to promote or hold the daily summary",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
) as dag:
    ingest = PythonOperator(
        task_id="ingest_solar_readings",
        python_callable=ingest_solar_readings,
    )
    validate = PythonOperator(
        task_id="validate_solar_readings",
        python_callable=validate_solar_readings,
        retries=2,
        retry_delay=timedelta(seconds=5),
    )
    score = PythonOperator(
        task_id="score_generation",
        python_callable=score_generation,
    )
    evaluate = PythonOperator(
        task_id="evaluate_generation",
        python_callable=evaluate_generation,
    )
    branch = BranchPythonOperator(
        task_id="choose_generation_path",
        python_callable=choose_generation_path,
    )
    promote = PythonOperator(
        task_id="promote_daily_summary",
        python_callable=promote_daily_summary,
    )
    hold = PythonOperator(
        task_id="hold_daily_summary",
        python_callable=hold_daily_summary,
    )
    finish = PythonOperator(
        task_id="finish_pipeline",
        python_callable=finish_pipeline,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    ingest >> validate >> score >> evaluate >> branch
    branch >> [promote, hold] >> finish
