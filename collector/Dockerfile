FROM python:3.12-slim

RUN useradd --system --no-create-home --shell /usr/sbin/nologin droplet \
    && mkdir -p /var/lib/droplet-collector \
    && chown droplet:droplet /var/lib/droplet-collector

WORKDIR /app
COPY --chown=root:root requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY --chown=root:root droplet_collector.py /app/droplet_collector.py
RUN chmod 0755 /app/droplet_collector.py

ENV PYTHONUNBUFFERED=1 \
    STATE_PATH=/var/lib/droplet-collector/state.json

USER droplet
CMD ["python", "/app/droplet_collector.py"]
