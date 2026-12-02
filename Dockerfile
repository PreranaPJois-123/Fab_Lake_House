# FAB-LAKEHOUSE dashboard image (used by Render; works with any Docker host).
#
#   docker build -t fab-lakehouse . && docker run -p 8501:8501 fab-lakehouse
#
# Java is required by PySpark (pipeline + company-dataset processing). The fab demo data is
# synthetic: it is generated and run through Bronze -> Silver -> Gold at build time, because
# data/ is not committed to Git.
FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# dependencies first so code-only changes reuse this layer
COPY app/requirements.txt app/requirements.txt
RUN pip install "pyspark>=3.5,<4.1" "pyyaml>=6" "openpyxl>=3.1" -r app/requirements.txt

COPY . .
RUN pip install --no-deps -e . \
    && python -m fablake.generate --out data/landing \
    && python -m fablake.pipeline --conf conf/local.yml \
    && rm -rf spark-warehouse metastore_db derby.log

EXPOSE 8501
# Render injects $PORT; default to 8501 elsewhere
CMD ["sh", "-c", "streamlit run app/streamlit_app.py --server.port ${PORT:-8501} --server.address 0.0.0.0 --server.headless true"]
