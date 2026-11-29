FROM python:3.12-slim

WORKDIR /app/producer
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY faa_producer.py .

ENTRYPOINT ["python", "-u", "faa_producer.py"]
