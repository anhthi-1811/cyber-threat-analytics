"""DAG khung: pipeline Batch của Cyber Threat Analytics.

check_raw_inventory -> bronze -> silver_build -> check_silver_ready -> detection --+
                                                                  \-> gold_build ---+-> record_pipeline_run

- Bước THẬT: check_raw_inventory (footer Raw), silver_build (job Batch tuần 1 `src.batch.week1` chạy
  trong container Spark 3.5.3 bằng `docker exec`), check_silver_ready (schema + _SUCCESS),
  detection (python -m detection, idempotent khi retry), record_pipeline_run (manifest lượt chạy).
- Bước CHỜ job Batch (bronze, gold_build): SKIP kèm lý do, không giả vờ thành công.
- silver_build_mode=skip: bỏ qua bước Spark và dùng Silver có sẵn ở `silver_dir` (fixture dev-v1).
- Không chạy Kafka/Streaming: Streaming là query riêng, không do DAG này điều phối.
- Mọi lệnh chạy bằng Python của dự án (CTA_TASK_PYTHON), Airflow chỉ điều phối.

Biến môi trường: CTA_REPO_ROOT (mặc định: thư mục cha của dags/), CTA_TASK_PYTHON (mặc định python3).
Container Spark: service `jupyter` trong docker-compose.yml (`docker compose up -d --no-deps jupyter`), repo được
mount ở /home/jovyan/work nên đường dẫn tương đối trên máy và trong container trùng nhau.
Đã kiểm chứng với Airflow 2.10.5 (venv riêng, SQLite, `airflow dags test`).
"""
from __future__ import annotations

import os
import shlex
import sys
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

REPO = Path(os.environ.get("CTA_REPO_ROOT", Path(__file__).resolve().parents[1])).resolve()
if str(REPO / "src") not in sys.path:
    sys.path.insert(0, str(REPO / "src"))

from orchestration import run_record as RR  # noqa: E402  (chỉ dùng thư viện chuẩn)
from orchestration.stages import STAGES, skip_reason  # noqa: E402

TASK_PYTHON = os.environ.get("CTA_TASK_PYTHON", "python3")
PREFIX = f"cd {shlex.quote(str(REPO))} && PYTHONPATH=src {shlex.quote(TASK_PYTHON)}"
PATH_PATTERN = r"^[A-Za-z0-9_./-]+$"   # đường dẫn tương đối/tuyệt đối đơn giản; chặn ký tự shell
DAG_ID = "cta_batch_pipeline"
NAME_PATTERN = r"^[A-Za-z0-9_.-]+$"     # tên container
SKIP_EXIT = 99                           # BashOperator: exit 99 -> task skipped

# Silver mà bước sau dùng: output của silver_build nếu bước này chạy, ngược lại params.silver_dir.
SILVER_DIR = "{{ ti.xcom_pull(task_ids='silver_build') or params.silver_dir }}"
SILVER_BUILT = "ti.xcom_pull(task_ids='silver_build')"

# Job Batch tuần 1 (src/batch/week1.py của Batch) trong container Spark. Đường dẫn phải tương đối
# (repo được mount cùng vị trí); output mới cho mỗi lượt vì job từ chối ghi đè.
SILVER_BUILD_CMD = """
{% if params.silver_build_mode == 'docker' %}
set -euo pipefail
cd """ + shlex.quote(str(REPO)) + """
RAW={{ params.raw_dir }}
OUT={{ params.batch_output_root }}/af-{{ ts_nodash }}
case "$RAW $OUT" in /*|*" /"*) echo "Đường dẫn phải tương đối với repo (dùng chung với container)" >&2; exit 2;; esac
docker exec {{ params.batch_container }} true || { echo "Container {{ params.batch_container }} chưa chạy: docker compose up -d --no-deps jupyter" >&2; exit 3; }
docker exec -w /home/jovyan/work \
  -e SPARK_LOCAL_IP=127.0.0.1 \
  -e PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1g pyspark-shell' \
  {{ params.batch_container }} \
  bash -c 'source /usr/local/bin/before-notebook.d/10spark-config.sh && exec python -m src.batch.week1 "$@"' week1 \
  --source-dir "$RAW" --output-dir "$OUT" --rows-per-file {{ params.silver_rows_per_file }}
test -f "$OUT/silver/_SUCCESS" && test -f "$OUT/manifest.json" || { echo "Job không để lại silver/_SUCCESS hoặc manifest.json" >&2; exit 4; }
echo "$OUT/silver"
{% else %}
echo "silver_build bỏ qua (silver_build_mode=skip); dùng silver_dir={{ params.silver_dir }}"
exit """ + str(SKIP_EXIT) + """
{% endif %}
"""


def _path_param(default: str, description: str) -> Param:
    return Param(default, type="string", pattern=PATH_PATTERN, description=description)


def _skip_pending(stage_key: str):
    stage = STAGES[stage_key]

    def _run(**_):
        if stage.status != "command":
            raise AirflowSkipException(skip_reason(stage))
    return _run


def _record(**context):
    dag_run = context["dag_run"]
    ti_self = context["ti"]
    states = {ti.task_id: ti.state for ti in dag_run.get_task_instances() if ti.task_id != ti_self.task_id}
    outputs = {t: RR.parse_last_json_line(ti_self.xcom_pull(task_ids=t))
               for t in ("check_raw_inventory", "silver_build", "check_silver_ready", "detection")}
    record = RR.summarize(DAG_ID, dag_run.run_id, context["ts"], states, outputs,
                          {k: skip_reason(s) for k, s in STAGES.items()}, dict(context["params"]))
    path = RR.write_record(record, REPO / context["params"]["pipeline_runs_dir"])
    print(f"Pipeline run record: {path} (status={record['status']})")
    if record["failed_tasks"]:
        # Ghi manifest xong mới báo lỗi, để lượt chạy bị đánh dấu failed thay vì success.
        raise AirflowFailException(f"Các task lỗi: {record['failed_tasks']} (xem {path})")
    return str(path)


with DAG(
    dag_id=DAG_ID,
    description="Raw -> Silver (job Batch tuần 1, container Spark) -> Detection; Bronze/Gold chờ job Batch",
    schedule=None,                       # chạy thủ công; lịch chạy chốt sau (C7)
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,                   # máy 8 GB: không chạy song song nhiều lượt
    default_args={"owner": "cta", "retries": 0},
    tags=["cta", "batch", "dev"],
    doc_md=__doc__,
    params={
        "raw_dir": _path_param("data/BigFlow-NIDS-V2-Merged-Parquet",
                               "Thư mục Raw 67 file (C8 chưa chốt: README dùng data/raw/bigflow)"),
        "silver_build_mode": Param("docker", type="string", enum=["docker", "skip"],
                                   description="docker: chạy job Batch trong container Spark; "
                                               "skip: dùng Silver có sẵn ở silver_dir"),
        "batch_container": Param("cta-jupyter", type="string", pattern=NAME_PATTERN,
                                 description="Container Spark 3.5.3 (service jupyter trong docker-compose.yml)"),
        "batch_output_root": _path_param("data/batch/dev-runs", "Gốc output Silver của mỗi lượt (tương đối repo)"),
        "silver_rows_per_file": Param(10_000, type="integer", minimum=1, maximum=1_000_000,
                                      description="Số dòng lấy từ mỗi file đại diện (part_0, part_10)"),
        "silver_dir": _path_param("data/batch/week1/dev-v1/silver",
                                  "Silver cho Detection khi silver_build_mode=skip"),
        "silver_require_success": Param(False, type="boolean",
                                        description="Bắt buộc _SUCCESS cho silver_dir có sẵn (fixture dev-v1 không có). "
                                                    "Silver do silver_build ghi luôn bị kiểm _SUCCESS"),
        "detection_output_root": _path_param("data/detection/runs", "Gốc thư mục output Detection"),
        "detection_fixture_ids_from_raw": Param(True, type="boolean",
                                                description="Silver chưa có _source_row: xác minh vị trí dòng "
                                                            "bằng Raw để tạo ID tạm (fixture)"),
        "pipeline_runs_dir": _path_param("data/pipeline/runs", "Nơi ghi manifest của mỗi lượt chạy"),
    },
    render_template_as_native_obj=False,
) as dag:
    check_raw_inventory = BashOperator(
        task_id="check_raw_inventory",
        bash_command=f"{PREFIX} -m orchestration.checks raw-inventory --raw-dir {{{{ params.raw_dir }}}}",
    )
    bronze = PythonOperator(task_id="bronze", python_callable=_skip_pending("bronze"))
    silver_build = BashOperator(
        task_id="silver_build",
        bash_command=SILVER_BUILD_CMD,
        skip_on_exit_code=SKIP_EXIT,
        trigger_rule=TriggerRule.NONE_FAILED,
        retries=0,                                   # job Spark: lỗi thì xem log, không tự chạy lại
        execution_timeout=pendulum.duration(minutes=30),
    )
    check_silver_ready = BashOperator(
        task_id="check_silver_ready",
        bash_command=(f"{PREFIX} -m orchestration.checks silver-ready --silver-dir {SILVER_DIR}"
                      " {{ '--require-success' if (params.silver_require_success or "
                      + SILVER_BUILT + ") else '' }}"),
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    gold_build = PythonOperator(task_id="gold_build", python_callable=_skip_pending("gold_build"),
                                trigger_rule=TriggerRule.NONE_FAILED)
    detection = BashOperator(
        task_id="detection",
        bash_command=(f"{PREFIX} -m detection"
                      f" --silver-dir {SILVER_DIR}"
                      " --output-root {{ params.detection_output_root }}"
                      " --run-id af-{{ ts_nodash }}"
                      " --processed-at {{ ts }}"
                      " --if-exists verify"
                      " {{ ('--raw-dir ' ~ params.raw_dir) if params.detection_fixture_ids_from_raw else '' }}"),
        trigger_rule=TriggerRule.NONE_FAILED,
        retries=1,
        retry_delay=pendulum.duration(seconds=30),
    )
    record_pipeline_run = PythonOperator(task_id="record_pipeline_run", python_callable=_record,
                                         trigger_rule=TriggerRule.ALL_DONE)

    check_raw_inventory >> bronze >> silver_build >> check_silver_ready
    check_silver_ready >> [detection, gold_build]
    [detection, gold_build] >> record_pipeline_run
