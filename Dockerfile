FROM python:3.14-slim@sha256:22eafb370920ad8b429e0aec3fff433e0669968519f5d60469d83729c138b28b
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY gateway.py runtimes.py dispatch.py native_adapter.py team.py discover.py codex_app_server.py /app/
USER 65532:65532
ENTRYPOINT ["python3", "-B", "/app/gateway.py"]
