# syntax=docker/dockerfile:1
FROM python:3.12-slim

LABEL org.opencontainers.image.title="solen-autoscaler" \
      org.opencontainers.image.description="Zero-dependency Kubernetes StatefulSet elastic autoscaler for solen Multi-VSR+ clusters" \
      org.opencontainers.image.source="https://github.com/jonaienq/solen" \
      org.opencontainers.image.licenses="MIT"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN groupadd -r -g 10001 solen \
    && useradd -r -u 10001 -g 10001 -s /usr/sbin/nologin solen

COPY --chmod=0555 solen_autoscaler.py /usr/local/bin/solen_autoscaler.py

USER 10001:10001

ENTRYPOINT ["python3", "/usr/local/bin/solen_autoscaler.py"]
