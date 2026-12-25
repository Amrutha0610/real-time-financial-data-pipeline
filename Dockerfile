FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home app

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pyproject.toml .
COPY src ./src
RUN pip install --no-cache-dir --no-deps . \
    && mkdir /checkpoints && chown app:app /checkpoints

USER app
# Download the Kafka connector and PostgreSQL driver now, so the container starts offline.
RUN python -c "from txstream.streams import get_spark; get_spark('512m').stop()"

ENV PYTHONUNBUFFERED=1 CHECKPOINT_DIR=/checkpoints
ENTRYPOINT ["txstream"]
CMD ["run"]
