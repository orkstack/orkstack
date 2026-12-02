# The Python provider fixture (docs/PROVIDER_CONTRACT.md): the standard
# library and nothing of OrkStack's. It runs as whatever non-root uid the
# Orker gives it.
FROM python:3.13-alpine@sha256:9ef1a599f863231c3d91e941389bfdc4a2d6070557243d54df1a4e57015b960e
COPY provider.py /usr/local/bin/provider.py
USER 65532:65532
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
ENTRYPOINT ["python3", "-I", "/usr/local/bin/provider.py"]
LABEL org.orkstack.service.contract='1'
LABEL org.orkstack.service.profile='provider/1'
LABEL org.orkstack.service.interface='{"schemaVersion":1,"profile":"provider","with":{"lifetimeSeconds":{"type":"number","default":3600},"secrets":{"type":"object"}},"provider":{"secrets":true,"credentials":true,"renew":true,"close":true}}'
