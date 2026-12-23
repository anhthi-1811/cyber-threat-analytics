"""DAG khung: pipeline Batch của Cyber Threat Analytics.

check_raw_inventory -> bronze_silver_build -> check_silver_ready -> detection --+
                                                         \\-> gold_build ---+-> record_pipeline_run

- Bước THẬT: check_raw_inventory (footer Raw), bronze_silver_build (job Batch tuần 2 `src/batch/week2.py`:
  Raw -> Bronze -> Silver + quarantine trong MỘT lệnh, chạy trong container Spark 3.5.3 bằng `docker exec`),
  check_silver_ready (schema + _SUCCESS), detection (python -m detection, idempotent khi retry),
  record_pipeline_run (manifest lượt chạy, kèm số dòng Batch và tóm tắt Gold).
- Gold build: job `src/batch/gold.py` ghi ba bảng Parquet, manifest và `_SUCCESS`.
- silver_build_mode=skip: bỏ qua bước Spark và dùng Silver có sẵn ở `silver_dir` (fixture dev-v2).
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

# Silver mà bước sau dùng: output của bronze_silver_build nếu bước này chạy, ngược lại params.silver_dir.
BUILD_TASK = "bronze_silver_build"
SILVER_DIR = "{{ ti.xcom_pull(task_ids='" + BUILD_TASK + "') or params.silver_dir }}"
SILVER_BUILT = "ti.xcom_pull(task_ids='" + BUILD_TASK + "')"
GOLD_BUILD_CMD = """
set -euo pipefail
cd """ + shlex.quote(str(REPO)) + """
SILVER=""" + SILVER_DIR + """
RID=af-{{ ts_nodash }}
OUT={{ params.gold_output_root }}/run_id=$RID
case "$SILVER $OUT" in /*|*" /"*) echo "Đường dẫn phải tương đối với repo (dùng chung với container)" >&2; exit 2;; esac
docker exec {{ params.batch_container }} true || { echo "Container {{ params.batch_container }} chưa chạy: docker compose up -d --no-deps jupyter" >&2; exit 3; }
docker exec -w /home/jovyan/work \\
  -e SPARK_LOCAL_IP=127.0.0.1 \\
  -e PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1g pyspark-shell' \\
  {{ params.batch_container }} \\
  bash -c 'source /usr/local/bin/before-notebook.d/10spark-config.sh && exec python -m src.batch.gold "$@"' gold \\
  --input "$SILVER" --output "$OUT" --run-id "$RID"
for f in _SUCCESS manifest.json label_summary/_SUCCESS flow_counts_by_hour/_SUCCESS protocol_port_summary/_SUCCESS; do
  test -e "$OUT/$f" || { echo "Job Gold không để lại $f" >&2; exit 4; }
done
echo "$OUT"
"""

# Job Batch tuần 2 (src/batch/week2.py của Batch, docs/batch_week2_handoff.md) trong container Spark.
# Đường dẫn phải tương đối (repo được mount cùng vị trí). Job bắt buộc output tên run_id=<id> và từ chối
# ghi đè, nên mỗi lượt có run_id riêng: af-<ts_nodash> (chỉ chữ, số, '-', hợp lệ với job).
# Chạy bằng `python -m` với PYSPARK_SUBMIT_ARGS (local[2], driver 1g): cùng cấu hình spark-submit trong handoff.
SILVER_BUILD_CMD = """
{% if params.silver_build_mode == 'docker' %}
set -euo pipefail
cd """ + shlex.quote(str(REPO)) + """
RAW={{ params.raw_dir }}
RID=af-{{ ts_nodash }}
OUT={{ params.batch_output_root }}/run_id=$RID
case "$RAW $OUT" in /*|*" /"*) echo "Đường dẫn phải tương đối với repo (dùng chung với container)" >&2; exit 2;; esac
docker exec {{ params.batch_container }} true || { echo "Container {{ params.batch_container }} chưa chạy: docker compose up -d --no-deps jupyter" >&2; exit 3; }
docker exec -w /home/jovyan/work \
  -e SPARK_LOCAL_IP=127.0.0.1 \
  -e PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1g pyspark-shell' \
  {{ params.batch_container }} \
  bash -c 'source /usr/local/bin/before-notebook.d/10spark-config.sh && exec python -m src.batch.week2 "$@"' week2 \
  --scope dev --input "$RAW" --output "$OUT" --run-id "$RID" \
  {{ ('--rows-per-file ' ~ params.silver_rows_per_file) if params.silver_rows_per_file else '' }}
for f in _SUCCESS manifest.json silver/_SUCCESS quarantine/_SUCCESS; do
  test -e "$OUT/$f" || { echo "Job không để lại $f" >&2; exit 4; }
done
test -d "$OUT/bronze" || { echo "Job không ghi Bronze" >&2; exit 4; }
echo "$OUT/silver"
{% else %}
echo "bronze_silver_build bỏ qua (silver_build_mode=skip); dùng silver_dir={{ params.silver_dir }}"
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
               for t in ("check_raw_inventory", BUILD_TASK, "check_silver_ready", "detection", "gold_build")}
    built = outputs.get(BUILD_TASK)
    if isinstance(built, str):
        outputs["batch_manifest"] = RR.batch_manifest_summary(REPO / built)
    gold_output = outputs.get("gold_build")
    if isinstance(gold_output, str):
        outputs["gold_manifest"] = RR.gold_manifest_summary(REPO / gold_output)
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
    description="Raw -> Bronze -> Silver -> Gold + Detection (Spark trong container)",
    schedule=None,                       # chạy thủ công; lịch chạy chốt sau (C7)
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,                   # máy 8 GB: không chạy song song nhiều lượt
    default_args={"owner": "cta", "retries": 0},
    tags=["cta", "batch", "dev"],
    doc_md=__doc__,
    params={
        "raw_dir": _path_param("data/BigFlow-NIDS-V2-Merged-Parquet",
                               "Thư mục chứa Raw; job tìm merged_part_0/10 bằng rglob (C8: đường dẫn là tham số)"),
        "silver_build_mode": Param("docker", type="string", enum=["docker", "skip"],
                                   description="docker: chạy job Batch trong container Spark; "
                                               "skip: dùng Silver có sẵn ở silver_dir"),
        "batch_container": Param("cta-jupyter", type="string", pattern=NAME_PATTERN,
                                 description="Container Spark 3.5.3 (service jupyter trong docker-compose.yml)"),
        "batch_output_root": _path_param("data/batch/dev-runs",
                                         "Gốc output Batch; mỗi lượt ghi vào <gốc>/run_id=af-<ts_nodash>/"),
        "silver_rows_per_file": Param(10_000, type="integer", minimum=0, maximum=1_000_000,
                                      description="Số dòng lấy từ mỗi file đại diện (part_0, part_10); "
                                                  "0 = toàn bộ 1.000.000 dòng mỗi file"),
        "silver_dir": _path_param("data/batch/week2/dev-v2/silver",
                                  "Silver cho Detection khi silver_build_mode=skip"),
        "silver_require_success": Param(True, type="boolean",
                                        description="Bắt buộc _SUCCESS cho silver_dir có sẵn (dev-v2 có; dev-v1 không). "
                                                    "Silver do bronze_silver_build ghi luôn bị kiểm _SUCCESS"),
        "detection_output_root": _path_param("data/detection/runs", "Gốc thư mục output Detection"),
        "gold_output_root": _path_param("data/gold", "Gốc output Gold; mỗi lượt ghi run_id=af-<ts_nodash>/"),
        "detection_fixture_ids_from_raw": Param(False, type="boolean",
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
    bronze_silver_build = BashOperator(
        task_id=BUILD_TASK,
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
    gold_build = BashOperator(task_id="gold_build", bash_command=GOLD_BUILD_CMD,
                              trigger_rule=TriggerRule.NONE_FAILED, retries=0,
                              execution_timeout=pendulum.duration(minutes=30))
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

    check_raw_inventory >> bronze_silver_build >> check_silver_ready
    check_silver_ready >> [detection, gold_build]
    [detection, gold_build] >> record_pipeline_run
