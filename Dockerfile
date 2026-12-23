FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY tastehub ./tastehub

RUN useradd --no-create-home tastehub
USER tastehub
