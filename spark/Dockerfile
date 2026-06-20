FROM apache/spark:3.5.0-python3
USER root
RUN pip install kafka-python requests
COPY job.py /app/job.py
CMD ["/opt/spark/bin/spark-submit", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0", \
     "/app/job.py"]
