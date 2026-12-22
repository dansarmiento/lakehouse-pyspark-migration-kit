# Databricks Runtime (DBR) 15.4 LTS parity image: OpenJDK 17 + Python 3.12 + PySpark 3.5 + Delta 3.2
FROM python:3.12-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SPARK_LOCAL_IP=127.0.0.1 \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        openjdk-17-jre-headless \
        procps \
    && ln -s "$(find /usr/lib/jvm -maxdepth 1 -type d -name 'java-17-openjdk-*' | head -n 1)" "${JAVA_HOME}" \
    && rm -rf /var/lib/apt/lists/*

ENV PATH="${JAVA_HOME}/bin:${PATH}"

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

RUN useradd --create-home --shell /bin/bash sparkuser

WORKDIR /app

COPY pyproject.toml ./
RUN uv pip install --system --no-cache \
        "pyspark>=3.5.3,<3.6" \
        "delta-spark>=3.2.1,<3.4" \
        duckdb \
        "pydantic>=2" \
        pydantic-settings \
        fastapi \
        uvicorn \
        "psycopg[binary,pool]" \
        numpy \
        pyarrow

COPY src ./src

RUN chown -R sparkuser:sparkuser /app

USER sparkuser

EXPOSE 4040 8000

CMD ["python3", "-c", "import pyspark, delta; print(f'pyspark={pyspark.__version__}')"]
