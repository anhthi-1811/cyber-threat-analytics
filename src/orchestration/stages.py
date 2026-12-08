"""Các bước của pipeline Batch và trạng thái hiện tại của từng bước.

Bước `pending` chưa có job chạy được theo hợp đồng C4 (một lệnh có --input/--output/--run-id,
_SUCCESS + exit code). DAG sẽ SKIP các bước này kèm lý do, không giả vờ thành công.
Bước `command` đã có job thật; DAG gọi job trong container Spark (`docker exec`).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional


@dataclass(frozen=True)
class Stage:
    task_id: str
    owner: str
    status: str                 # "command" | "pending"
    description: str
    blocker: Optional[str] = None
    command: Optional[str] = None


STAGES: Dict[str, Stage] = {
    "bronze": Stage("bronze", "batch", "pending", "Raw -> Bronze theo nhóm schema",
                    blocker="Chưa có job Bronze trong repo; chờ entrypoint theo C4"),
    # Tạm dùng entry point tuần 1 đã bàn giao (Raw -> Silver mẫu, ghi _SUCCESS, exit code != 0 khi lỗi).
    # Chưa có --run-id: run_id nằm trong đường dẫn output. Thay bằng lệnh tích hợp khi Batch gửi (C4).
    "silver_build": Stage("silver_build", "batch", "command", "Raw -> Silver + quarantine (mẫu tuần 1)",
                          command="docker exec <container> python -m src.batch.week1 --source-dir <raw_dir> "
                                  "--output-dir <batch_output_root>/af-<ts_nodash> --rows-per-file <n>"),
    "gold_build": Stage("gold_build", "batch", "pending", "Silver -> Gold (label_summary, flow_counts_by_hour, "
                                                        "protocol_port_summary)",
                        blocker="Chưa có job Gold; schema Gold chờ chốt C3"),
}


def skip_reason(stage: Stage) -> str:
    if stage.status == "command":
        return f"[{stage.owner}] {stage.description}: bỏ qua theo tham số silver_build_mode=skip"
    return f"[{stage.owner}] {stage.description}: chưa có job ({stage.blocker})"
