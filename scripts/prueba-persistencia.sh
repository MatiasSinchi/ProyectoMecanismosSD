#!/usr/bin/env bash
# Prueba: un pedido sobrevive a docker compose down (sin -v) y a volver a levantar el sistema.
set -uo pipefail
cd "$(dirname "$0")/.."
BASE=${BASE_URL:-http://localhost:${HTTP_PORT:-8088}}

echo "### $(date)"
echo "### 1. Crear pedido"
SAL=$(curl -s -X POST "$BASE/pedidos" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: persistencia-$(date +%s)" -d '{"producto": "sandwich", "cantidad": 1}')
echo "$SAL"
ID=$(echo "$SAL" | sed -E 's/.*"id":"([^"]+)".*/\1/')

echo; echo "### 2. Esperar a que la cocina lo marque LISTO"
sleep 6
curl -s "$BASE/pedidos/$ID/estado"; echo

echo; echo "### 3. docker compose down (elimina contenedores y redes, conserva volúmenes)"
docker compose down 2>&1 | grep -E "Removed|Network" | tail -4
echo "Contenedores del proyecto: $(docker compose ps -aq | wc -l | tr -d ' ')"
docker volume ls --format '{{.Name}}' | grep campusbite

echo; echo "### 4. Volver a levantar con el comando de arranque"
bash scripts/iniciar.sh >/dev/null 2>&1 && echo "bash scripts/iniciar.sh -> OK"
docker compose ps --format 'table {{.Service}}\t{{.CreatedAt}}\t{{.Status}}' | head -4

echo; echo "### 5. Consultar el mismo ID en los contenedores nuevos"
curl -s -i "$BASE/pedidos/$ID/estado" | grep -E "HTTP/|X-Upstream|^\{"
