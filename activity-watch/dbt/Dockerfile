FROM python:3.11-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential git libsasl2-dev libldap2-dev libssl-dev netcat-openbsd \
    && pip install --no-cache-dir "dbt-core==1.9.0" "dbt-spark[PyHive]==1.9.0" \
    && apt-get purge -y build-essential \
    && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/app
