"""Logic điều phối pipeline Batch, độc lập với Airflow.

- `checks`: lệnh kiểm tra chạy bằng Python của dự án (pandas/pyarrow), được DAG gọi qua BashOperator.
- `stages`: danh sách bước của pipeline, bước nào đã có job thật, bước nào đang chờ ai (hợp đồng nào).
- `run_record`: ghi manifest của một lượt chạy pipeline (chỉ dùng thư viện chuẩn, chạy trong Airflow).
"""
