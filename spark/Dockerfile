FROM bitnami/spark:3.5.0
USER root
RUN pip install kafka-python
COPY job.py /app/job.py
CMD ["spark-submit", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0", \
     "/app/job.py"]
