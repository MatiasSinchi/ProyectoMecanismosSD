#!/usr/bin/env bash
# Prueba: se detiene una réplica de la API mientras se crean pedidos por el proxy.
#   Fase A: docker kill (parada manual desde Docker).
#   Fase B: el proceso muere con SIGKILL sin pasar por Docker (caída real del proceso).
# Usar con el sistema levantado. Cada pedido usa su propia Idempotency-Key.
set -uo pipefail
cd "$(dirname "$0")/.."
BASE=${BASE_URL:-http://localhost:${HTTP_PORT:-8088}}

lote() { # lote <prefijo> <comando que detiene la réplica en el POST 8>
python3 -I - "$BASE" "$1" "$2" <<'PY'
import json, subprocess, sys, time, urllib.request, urllib.error
base, prefijo, comando = sys.argv[1:4]
def post(clave):
    req = urllib.request.Request(base + "/pedidos", method="POST",
        data=json.dumps({"producto": "cafe", "cantidad": 1}).encode(),
        headers={"Content-Type": "application/json", "Idempotency-Key": clave})
    return urllib.request.urlopen(req, timeout=10)
fallidos = []
for i in range(1, 31):
    if i == 8:
        subprocess.run(comando, shell=True, capture_output=True)
        print(f"--- {time.strftime('%H:%M:%S')} {comando}")
    clave = f"{prefijo}-{i}"
    try:
        with post(clave) as r:
            print(f"{time.strftime('%H:%M:%S')} POST {i:2} -> {r.status} upstream={r.headers.get('X-Upstream')}")
    except urllib.error.HTTPError as e:
        print(f"{time.strftime('%H:%M:%S')} POST {i:2} -> {e.code} upstream={e.headers.get('X-Upstream')}")
        fallidos.append(clave)
    except Exception as e:
        print(f"{time.strftime('%H:%M:%S')} POST {i:2} -> ERROR {e}")
        fallidos.append(clave)
    time.sleep(0.2)
print(f"\nFallidos: {len(fallidos)}")
for clave in fallidos:
    with post(clave) as r:
        print(f"Reintento {clave} con la misma clave -> {r.status}")
PY
}

contar() {
  docker compose exec -T db sh -c "psql -U \$POSTGRES_USER -d \$POSTGRES_DB -c \"SELECT count(*) AS pedidos, count(DISTINCT clave) AS claves FROM pedidos WHERE clave LIKE '$1-%'\""
}

echo "### $(date)"
echo "### Réplicas antes de la prueba"
docker compose ps api --format 'table {{.Name}}\t{{.Status}}'

VICTIMA=$(docker compose ps -q api | head -1)
NOMBRE=$(docker inspect -f '{{.Name}}' "$VICTIMA" | tr -d /)
docker inspect -f "{{.Name}} estado={{.State.Status}} reinicios={{.RestartCount}} iniciado={{.State.StartedAt}}" "$VICTIMA"
PREFIJO="caida-a-$(date +%s)"
echo; echo "### FASE A: 30 POST por el proxy; en el POST 8 se ejecuta docker kill sobre $NOMBRE"
lote "$PREFIJO" "docker kill -s SIGKILL $NOMBRE"
echo; echo "### Pedidos en PostgreSQL (debe haber 30, uno por clave)"
contar "$PREFIJO"
echo "### $NOMBRE 15 s después"
sleep 15
docker inspect -f '{{.Name}} estado={{.State.Status}} reinicios={{.RestartCount}} iniciado={{.State.StartedAt}}' "$VICTIMA"

echo; echo "### Se vuelve a levantar la réplica: docker compose up -d api"
docker compose up -d --wait api >/dev/null 2>&1
docker compose ps api --format 'table {{.Name}}\t{{.Status}}'
docker inspect -f "{{.Name}} estado={{.State.Status}} reinicios={{.RestartCount}} iniciado={{.State.StartedAt}}" "$VICTIMA"

PID=$(docker inspect -f '{{.State.Pid}}' "$VICTIMA")
PREFIJO="caida-b-$(date +%s)"
echo; echo "### FASE B: 30 POST; en el POST 8 el proceso uvicorn de $NOMBRE (PID $PID en el host Docker) muere con SIGKILL sin pasar por Docker"
lote "$PREFIJO" "docker run --rm --privileged --pid=host --user 0 --entrypoint kill nginxinc/nginx-unprivileged:1.28.0-alpine -9 $PID"
echo; echo "### Pedidos en PostgreSQL (debe haber 30, uno por clave)"
contar "$PREFIJO"
echo "### $NOMBRE 15 s después"
sleep 15
docker inspect -f '{{.Name}} estado={{.State.Status}} reinicios={{.RestartCount}} iniciado={{.State.StartedAt}}' "$VICTIMA"
docker compose ps api --format 'table {{.Name}}\t{{.Status}}'
