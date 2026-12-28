# syntax=docker/dockerfile:1
FROM python:3.12-slim

LABEL org.opencontainers.image.title="aorta-autoscaler" \
      org.opencontainers.image.description="Zero-dependency Kubernetes StatefulSet elastic autoscaler for aorta Multi-VSR+ clusters" \
      org.opencontainers.image.source="https://github.com/jonaienq/aorta" \
      org.opencontainers.image.licenses="MIT"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN groupadd -r -g 10001 aorta \
    && useradd -r -u 10001 -g 10001 -s /usr/sbin/nologin aorta

COPY --chmod=0555 aorta_autoscaler.py /usr/local/bin/aorta_autoscaler.py

USER 10001:10001

ENTRYPOINT ["python3", "/usr/local/bin/aorta_autoscaler.py"]
