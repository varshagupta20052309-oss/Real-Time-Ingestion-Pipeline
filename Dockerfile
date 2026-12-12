FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt pyproject.toml ./
RUN pip install --no-cache-dir -r requirements.txt confluent-kafka

COPY config ./config
COPY src ./src

ENV PYTHONPATH=/app/src
CMD ["python3", "-m", "pipeline.cli", "consume"]
