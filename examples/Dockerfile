FROM python:3.12-slim
WORKDIR /app
ENV PYTHONPATH=/app/sdk/python PYTHONUNBUFFERED=1
COPY sdk/python sdk/python
COPY examples examples
USER 65534:65534
