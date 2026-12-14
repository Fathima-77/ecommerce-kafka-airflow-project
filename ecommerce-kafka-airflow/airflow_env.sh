#!/usr/bin/env bash
# airflow_env.sh - tells Airflow where this project lives.
# Use it in every terminal where you run an "airflow ..." command:
#     source airflow_env.sh
#
# (Must be "sourced", not executed, so the variables stay in your terminal.)

# Folder of THIS file = the project root
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Airflow's own files (database, logs, config) go OUTSIDE the project folder,
# so they never end up on GitHub.
export AIRFLOW_HOME="$HOME/airflow-ecommerce"

# Tell Airflow to read DAGs from this project's dags/ folder
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_DIR/dags"

# Hide the ~60 built-in example DAGs so only our DAG is shown
export AIRFLOW__CORE__LOAD_EXAMPLES=False

echo "AIRFLOW_HOME=$AIRFLOW_HOME"
echo "DAGS_FOLDER=$AIRFLOW__CORE__DAGS_FOLDER"
