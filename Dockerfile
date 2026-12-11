# One image for both roles: `vitalstream stream` (Spark driver, needs a JRE) and `vitalstream serve`.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY sql ./sql
RUN pip install .
RUN useradd --create-home svc && chown -R svc /app
USER svc
ENV VITALS_KAFKA=kafka:9092 \
    VITALS_PG=postgresql://vitals:vitals@postgres:5432/vitals
EXPOSE 8600
CMD ["vitalstream", "serve", "--port", "8600"]
