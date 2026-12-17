# SEN 337 Assignment 3 — Working Airflow DAGs

**Name:** aqeel · **Enrollment number:** 02-131232-097  
**Repository:** [AqeelLaghari/sen337-assignment3-airflow](https://github.com/AqeelLaghari/sen337-assignment3-airflow)

These examples use small, local sample datasets about rooftop solar generation in Karachi. They do not need a cloud account or paid service.

## DAGs

- **DAG 1 — Fan-out/fan-in:** `karachi_solar_fan_out_fan_in` writes and validates sample inverter readings, calculates average and peak generation in parallel, then joins both results into a report. The final task uses the non-default `all_done` trigger rule.
- **DAG 2 — Branching pipeline:** `karachi_solar_branching_pipeline` ingests and validates inverter readings, scores their generation efficiency, and uses an XCom evaluation result to promote or hold the summary. Validation is configured with retries and a retry delay.
- **DAG 3 — Scheduled and idempotent:** `karachi_solar_scheduled_idempotent` calculates and publishes a daily report with a `BashOperator`; the output filename uses the logical date, so rerunning that date overwrites the same report. **Catchup is disabled because this sample report is intended to run for new schedule intervals, not backfill every date since the start date.**

## Setup and run

The DAG imports target **Apache Airflow 3.x** and its Standard provider. Use a Python version supported by the Airflow release you install (Python 3.11 is used in the example below). Airflow installs should use the official constraints file for the selected Airflow and Python versions.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
AIRFLOW_VERSION=3.1.3
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"
pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
pip install -r requirements.txt --constraint "${CONSTRAINT_URL}"
export AIRFLOW_HOME="$(pwd)/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/dags"
airflow db migrate
airflow standalone
```

`airflow standalone` starts the local Airflow services and prints the login details for the local UI. Open the URL it reports, confirm all three DAGs load without import errors, and trigger each DAG once. The sample input, intermediate files, and reports are created under `dags/data/` and are excluded from Git.

## Airflow screenshots

After running the DAGs locally, save screenshots of each DAG's Graph view and one successful run in `screenshots/`:

- `screenshots/dag1_graph.png`
- `screenshots/dag2_graph.png`
- `screenshots/dag3_graph.png`
- `screenshots/successful_run.png`
