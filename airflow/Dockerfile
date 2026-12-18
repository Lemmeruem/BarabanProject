FROM apache/airflow:2.10.5-python3.11

USER airflow

RUN pip install --no-cache-dir \
    "numpy<2.0.0" \
    "pyarrow==18.1.0" \
    "psycopg[binary]>=3.2.0" \
    "python-dotenv>=1.0.0"
