FROM python:3.11-slim
RUN pip install --no-cache-dir --root-user-action=ignore confluent-kafka==2.6.1
WORKDIR /app
ENTRYPOINT ["python", "-u"]
