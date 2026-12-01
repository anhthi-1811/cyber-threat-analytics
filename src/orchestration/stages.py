"""Các bước của pipeline Batch và trạng thái hiện tại của từng bước.

Bước `pending` chưa có job chạy được theo hợp đồng C4 (một lệnh có --input/--output/--run-id,
_SUCCESS + exit code). DAG sẽ SKIP các bước này kèm lý do, không giả vờ thành công.
Khi có job Batch, chuyển `status` sang "command" và điền `command` (template).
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
    "silver_build": Stage("silver_build", "batch", "pending", "Bronze/Raw -> Silver + quarantine",
                          blocker="src/batch/week1.py chỉ có trên branch batch/week1-silver-handoff, chưa có "
                                  "--run-id/_SUCCESS theo C4; cần Spark + Java (không có trên host)"),
    "gold_build": Stage("gold_build", "batch", "pending", "Silver -> Gold (label_summary, flow_counts_by_hour, "
                                                        "protocol_port_summary)",
                        blocker="Chưa có job Gold; schema Gold chờ chốt C3"),
}


def skip_reason(stage: Stage) -> str:
    return f"[{stage.owner}] {stage.description}: chưa có job ({stage.blocker})"
