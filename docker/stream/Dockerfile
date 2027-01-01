FROM python:3.11-slim AS base

# procps provides `ps`, which Spark's start scripts use.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Dependencies come before the source, so a code change does not download Spark again.
COPY pyproject.toml ./
RUN python -c "import tomllib; p = tomllib.load(open('pyproject.toml', 'rb'))['project']; \
print('\n'.join(p['dependencies'] + p['optional-dependencies']['stream']))" > /tmp/requirements.txt \
    && pip install --no-cache-dir -r /tmp/requirements.txt

# The Delta and Kafka jars are baked in, so starting never depends on Maven.
COPY docker/stream/fetch_jars.py /tmp/
RUN python /tmp/fetch_jars.py && rm -rf /tmp/*

# A new volume mounted at /data takes over this ownership.
RUN useradd --create-home app && mkdir /data && chown app /data

COPY src ./src
RUN pip install --no-cache-dir --no-deps .


FROM base AS test
RUN python -c "import tomllib; p = tomllib.load(open('pyproject.toml', 'rb'))['project']; \
print('\n'.join(p['optional-dependencies']['dev']))" > /tmp/dev.txt \
    && pip install --no-cache-dir -r /tmp/dev.txt
COPY tests ./tests
USER app
ENTRYPOINT ["pytest", "-p", "no:cacheprovider"]
CMD ["tests/spark"]


FROM base AS stream
USER app
ENTRYPOINT ["tradeguard"]
CMD ["stream"]
