#!/usr/bin/env bash
# Prueba: API original (estado en memoria) con dos réplicas en la red interna.
set -uo pipefail
NET=campusbite_interna
IMG=campusbite-api

req() { # req <contenedor-origen> <metodo> <url> [clave] [json]
  docker exec "$1" python -c '
import sys, urllib.request, urllib.error
m, url = sys.argv[1], sys.argv[2]
clave = sys.argv[3] if len(sys.argv) > 3 else ""
data = sys.argv[4].encode() if len(sys.argv) > 4 else None
h = {"Content-Type": "application/json"}
if clave: h["Idempotency-Key"] = clave
r = urllib.request.Request(url, data=data, headers=h, method=m)
try:
    with urllib.request.urlopen(r, timeout=10) as resp: print(resp.status, resp.read().decode())
except urllib.error.HTTPError as e: print(e.code, e.read().decode())
' "${@:2}"
}

docker rm -f mem-1 mem-2 >/dev/null 2>&1
echo "### $(date)"
echo "### Dos réplicas de main:app (pedidos en memoria) en la red $NET"
for n in 1 2; do
  docker run -d --name mem-$n --network $NET -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
    $IMG uvicorn main:app --host 0.0.0.0 --port 8000 >/dev/null
done
sleep 4
docker ps --filter name=mem- --format 'table {{.Names}}\t{{.Image}}\t{{.Command}}\t{{.Status}}'

CLAVE="memoria-$(date +%s)"
BODY='{"producto": "empanada", "cantidad": 2}'

echo; echo "### 1. POST /pedidos en mem-1 (Idempotency-Key: $CLAVE)"
SAL=$(req mem-1 POST http://mem-1:8000/pedidos "$CLAVE" "$BODY"); echo "$SAL"
ID=$(echo "$SAL" | sed -E 's/.*"id":"([^"]+)".*/\1/')

echo; echo "### 2. GET estado en mem-1 (la réplica que lo creó)"
req mem-1 GET http://mem-1:8000/pedidos/$ID/estado

echo; echo "### 3. GET estado en mem-2 (la otra réplica)"
req mem-1 GET http://mem-2:8000/pedidos/$ID/estado

echo; echo "### 4. Reintento del mismo POST con la misma clave, atendido por mem-2"
req mem-1 POST http://mem-2:8000/pedidos "$CLAVE" "$BODY"

echo; echo "### 5. Reintento del mismo POST con la misma clave, atendido por mem-1"
req mem-1 POST http://mem-1:8000/pedidos "$CLAVE" "$BODY"

echo; echo "### 5b. Se esperan 8 s (cocina tarda 3 s) y se consulta en mem-1"
sleep 8; req mem-1 GET http://mem-1:8000/pedidos/$ID/estado

echo; echo "### 6. Se reinicia mem-1 y se consulta el pedido otra vez"
docker restart mem-1 >/dev/null; sleep 4
req mem-1 GET http://mem-1:8000/pedidos/$ID/estado

echo; echo "### 7. Logs del hilo consumidor de PedidoListo en mem-2:"
docker logs mem-2 2>&1 | grep -iE "kafka|error|esperando|connect" | head -5

docker rm -f mem-1 mem-2 >/dev/null
echo; echo "### Contenedores de prueba eliminados"
