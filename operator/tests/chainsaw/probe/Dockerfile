FROM debian:trixie-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -r -g 10001 probe \
    && useradd -r -u 10001 -g 10001 -s /usr/sbin/nologin -d /nonexistent probe

COPY solen_probe.py /usr/local/bin/solen_probe.py
RUN chmod 0755 /usr/local/bin/solen_probe.py

USER 10001:10001
EXPOSE 8090

ENTRYPOINT ["python3", "/usr/local/bin/solen_probe.py"]
