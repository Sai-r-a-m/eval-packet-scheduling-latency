FROM apache/airflow:2.6.0-python3.9
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir "apache-airflow==2.6.0" -r /tmp/requirements-airflow.txt
