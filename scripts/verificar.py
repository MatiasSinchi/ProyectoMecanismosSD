"""Prueba de flujo e idempotencia entre réplicas. Usar con sistema activo."""
import json
import os
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

base = os.getenv('BASE_URL', 'http://localhost:8088')
key = str(uuid4())

def crear(_):
    req = urllib.request.Request(base + '/pedidos', data=json.dumps({'producto': 'cafe', 'cantidad': 2}).encode(),
        headers={'Content-Type': 'application/json', 'Idempotency-Key': key})
    with urllib.request.urlopen(req, timeout=20) as response:
        value = json.load(response)
        print('POST', response.status, value['id'], response.headers.get('X-Upstream'))
        return value['id']

with ThreadPoolExecutor(max_workers=8) as pool:
    ids = list(pool.map(crear, range(16)))
assert len(set(ids)) == 1, 'La misma clave creó distintos pedidos'
print('ID para probar persistencia:', ids[0])
for attempt in range(30):
    with urllib.request.urlopen(base + '/pedidos/' + ids[0] + '/estado', timeout=5) as response:
        pedido = json.load(response)
    if pedido['estado'] == 'LISTO':
        print('OK: flujo completo e idempotencia concurrente', pedido)
        break
    time.sleep(1)
else:
    raise AssertionError('No pasó a LISTO')
