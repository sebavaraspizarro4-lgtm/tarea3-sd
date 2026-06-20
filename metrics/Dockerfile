FROM python:3.12-slim
WORKDIR /app
RUN pip install flask numpy kafka-python
COPY main.py .
CMD ["python", "main.py"]
