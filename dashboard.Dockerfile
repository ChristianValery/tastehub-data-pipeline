FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
COPY dashboard/requirements.txt dashboard/
RUN pip install --no-cache-dir -r dashboard/requirements.txt

COPY .streamlit ./.streamlit
COPY tastehub ./tastehub
COPY dashboard ./dashboard

RUN useradd --create-home tastehub
USER tastehub

CMD ["python", "-m", "streamlit", "run", "dashboard/streamlit_app.py", "--server.headless=true", "--server.address=0.0.0.0"]
