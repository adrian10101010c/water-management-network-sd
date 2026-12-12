FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir flask requests

COPY . .

EXPOSE 8080

ENV CENTRAL_URL=http://central:8081
ENV API_PORT=8080
ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "api_central.py"]