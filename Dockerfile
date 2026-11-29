FROM python:3.12.8-slim AS base
WORKDIR /app
COPY deploy/requirements.txt ./requirements.txt
RUN --mount=type=secret,id=ca \
    if [ -f /run/secrets/ca ]; then export PIP_CERT=/run/secrets/ca; fi; \
    pip install --no-cache-dir -r requirements.txt
RUN useradd --uid 10001 --create-home app
COPY *.py ./
COPY deploy ./deploy
RUN chown -R 10001:10001 /app && chmod -R u+rX /app
ENV PYTHONUNBUFFERED=1
USER 10001
FROM base AS api
CMD ["uvicorn", "deploy.api:app", "--host", "0.0.0.0", "--port", "8000"]
FROM base AS cocina
CMD ["python", "cocina.py"]
FROM base AS caja
CMD ["python", "caja.py"]
FROM base AS ventas
CMD ["python", "ventas.py"]
