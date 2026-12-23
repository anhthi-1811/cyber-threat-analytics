"""Các bước của pipeline Batch và trạng thái hiện tại của từng bước.

Bước `pending` chưa có job chạy được theo hợp đồng C4 (một lệnh có --input/--output/--run-id,
_SUCCESS + exit code). DAG sẽ SKIP các bước này kèm lý do.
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
    # Entry point tuần 2 đã bàn giao (docs/batch_week2_handoff.md): một lệnh làm Raw -> Bronze -> Silver +
    # quarantine cho 2 file đại diện, có --run-id, output run_id=<id>/, manifest + _SUCCESS, từ chối ghi đè.
    "bronze_silver_build": Stage("bronze_silver_build", "batch", "command",
                                 "Raw -> Bronze -> Silver + quarantine (dev 2 file, job tuần 2)",
                                 command="docker exec <container> python -m src.batch.week2 --scope dev --input <raw_dir> "
                                         "--output <batch_output_root>/run_id=af-<ts_nodash> --run-id af-<ts_nodash> "
                                         "[--rows-per-file <n>]"),
    "gold_build": Stage("gold_build", "batch", "command", "Silver -> Gold (label_summary, flow_counts_by_hour, "
                                                        "protocol_port_summary)",
                        command="docker exec <container> python -m src.batch.gold --input <silver_dir> "
                                "--output <gold_output_root>/run_id=<id> --run-id <id>"),
}


def skip_reason(stage: Stage) -> str:
    if stage.status == "command":
        return f"[{stage.owner}] {stage.description}: bỏ qua theo tham số silver_build_mode=skip"
    return f"[{stage.owner}] {stage.description}: chưa có job ({stage.blocker})"
