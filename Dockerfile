# Python 3.9 base image on purpose: this project targets 3.9+ (see
# pyproject.toml requires-python) and building the image against the
# oldest supported interpreter is the cheapest possible compatibility
# check.
FROM python:3.9-slim

WORKDIR /app

COPY pyproject.toml requirements.txt requirements-dev.txt README.md LICENSE ./
COPY src ./src
COPY reference ./reference

RUN pip install --no-cache-dir --upgrade pip \
 && pip install --no-cache-dir -e ".[duckdb]"

RUN mkdir -p /app/data /app/output

ENTRYPOINT ["cdr-billing"]
CMD ["--help"]
