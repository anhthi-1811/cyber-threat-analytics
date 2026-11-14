# JupyterLab + PySpark 3.5.3 (Java 17, Scala 2.12) từ bộ image chính thức của Jupyter
FROM quay.io/jupyter/pyspark-notebook:spark-3.5.3

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && \
    fix-permissions "${CONDA_DIR}" && \
    fix-permissions "/home/${NB_USER}"

# Thư mục checkpoint / cache được mount volume, tạo sẵn để đúng quyền user jovyan
RUN mkdir -p /home/${NB_USER}/checkpoints /home/${NB_USER}/.ivy2 && \
    fix-permissions "/home/${NB_USER}"
