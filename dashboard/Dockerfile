FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir Flask==3.1.3 gunicorn==27.0.1 psycopg2-binary==2.9.13 confluent-kafka==2.16.2
COPY . /app/dashboard/
USER 1000
CMD ["gunicorn","--bind","0.0.0.0:8000","--threads","4","dashboard.server:app"]
