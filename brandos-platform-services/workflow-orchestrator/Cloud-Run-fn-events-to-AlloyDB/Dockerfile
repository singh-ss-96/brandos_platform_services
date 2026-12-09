FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py processing.py ./

CMD ["functions-framework", "--target=handle_pubsub", "--signature-type=cloudevent", "--port=8080"]
