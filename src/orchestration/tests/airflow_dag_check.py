"""Kiểm tra cấu trúc DAG bằng chính Airflow (chạy bằng Python của venv Airflow, không cần pytest).

    AIRFLOW_HOME=~/.venvs/cta-airflow-home ~/.venvs/cta-airflow/bin/python src/orchestration/tests/airflow_dag_check.py

Không đặt file này trong dags/ (Airflow sẽ parse mọi file ở đó). Tên không bắt đầu bằng test_ để pytest
của .venv dự án (không có Airflow) không thu thập.
"""
from pathlib import Path

from airflow.models import DagBag
from airflow.utils.trigger_rule import TriggerRule

DAGS = Path(__file__).resolve().parents[3] / "dags"
bag = DagBag(dag_folder=str(DAGS), include_examples=False)
assert not bag.import_errors, bag.import_errors
dag = bag.get_dag("cta_batch_pipeline")
assert dag is not None
expected_up = {
    "check_raw_inventory": set(), "bronze_silver_build": {"check_raw_inventory"},
    "check_silver_ready": {"bronze_silver_build"}, "detection": {"check_silver_ready"},
    "gold_build": {"check_silver_ready"}, "record_pipeline_run": {"detection", "gold_build"},
}
assert {t.task_id: set(t.upstream_task_ids) for t in dag.tasks} == expected_up
rules = {t.task_id: t.trigger_rule for t in dag.tasks}
assert rules["record_pipeline_run"] == TriggerRule.ALL_DONE
assert all(rules[t] == TriggerRule.NONE_FAILED for t in ["bronze_silver_build", "check_silver_ready", "detection", "gold_build"])
assert dag.schedule_interval is None and dag.max_active_runs == 1 and not dag.catchup
assert dag.get_task("detection").retries == 1 and "--if-exists verify" in dag.get_task("detection").bash_command
sb = dag.get_task("bronze_silver_build")
assert type(sb).__name__ == "BashOperator" and sb.retries == 0 and sb.skip_on_exit_code == [99]
assert "src.batch.week2" in sb.bash_command and "--run-id" in sb.bash_command and "run_id=$RID" in sb.bash_command
assert "_SUCCESS" in sb.bash_command and "bronze" in sb.bash_command
for t in ("check_silver_ready", "detection"):
    assert "xcom_pull(task_ids='bronze_silver_build')" in dag.get_task(t).bash_command
gb = dag.get_task("gold_build")
assert type(gb).__name__ == "BashOperator" and gb.retries == 0
assert "src.batch.gold" in gb.bash_command and "gold_output_root" in gb.bash_command
assert all(p.schema.get("pattern") or p.schema.get("enum")
           for k, p in dag.params.items() if p.schema.get("type") == "string")
assert dag.params["silver_build_mode"] == "docker" and dag.params["silver_dir"] == "data/batch/week2/dev-v2/silver"
print("DAG structure OK:", sorted(expected_up))
