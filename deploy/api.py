"""API persistente; el original main.py se conserva para comparar el estado en memoria."""
import json
import os
import threading
from contextlib import asynccontextmanager
from uuid import uuid4
import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI, Header, HTTPException, Response
from pydantic import BaseModel, Field, field_validator
from confluent_kafka import Consumer
from kafka_config import publicar_evento

def db():
    return psycopg.connect(host=os.getenv('DB_HOST', 'db'), dbname=os.environ['POSTGRES_DB'],
                          user=os.environ['POSTGRES_USER'], password=os.environ['POSTGRES_PASSWORD'], row_factory=dict_row)

class Entrada(BaseModel):
    producto: str = Field(min_length=1, max_length=100)
    cantidad: int = Field(gt=0, le=100)

    @field_validator('producto')
    @classmethod
    def limpiar(cls, value):
        value = value.strip()
        if not value:
            raise ValueError('Producto vacío')
        return value

def publicar_pendientes(stop):
    while not stop.wait(0.5):
        try:
            with db() as conn:
                rows = conn.execute('SELECT id, evento FROM outbox WHERE NOT enviado ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 10').fetchall()
                for row in rows:
                    publicar_evento('campusbite.pedidos', row['evento'])
                    conn.execute('UPDATE outbox SET enviado=true WHERE id=%s', (row['id'],))
        except Exception as exc:
            print('Outbox reintentará:', exc, flush=True)

def escuchar(stop):
    consumer = Consumer({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'),
                         'group.id': 'servicio-pedidos', 'auto.offset.reset': 'earliest', 'enable.auto.commit': False})
    consumer.subscribe(['campusbite.pedidos-listos'])
    try:
        while not stop.is_set():
            message = consumer.poll(1)
            if message is None or message.error():
                continue
            try:
                evento = json.loads(message.value())
                with db() as conn:
                    conn.execute('UPDATE pedidos SET estado=%s WHERE id=%s', (evento['estado'], evento['pedidoId']))
                consumer.commit(message=message, asynchronous=False)
            except Exception as exc:
                # Salir sin confirmar permite recuperar el evento al reiniciar.
                print('Error actualizando estado:', exc, flush=True)
                os._exit(1)
    finally:
        consumer.close()

@asynccontextmanager
async def lifespan(app):
    with db() as conn:
        conn.execute('SELECT pg_advisory_xact_lock(123456789)')
        conn.execute('CREATE TABLE IF NOT EXISTS pedidos (id TEXT PRIMARY KEY, clave TEXT UNIQUE NOT NULL, producto TEXT NOT NULL, cantidad INTEGER NOT NULL, estado TEXT NOT NULL)')
        conn.execute('CREATE TABLE IF NOT EXISTS outbox (id BIGSERIAL PRIMARY KEY, evento JSONB NOT NULL, enviado BOOLEAN NOT NULL DEFAULT false)')
    stop = threading.Event()
    threads = [threading.Thread(target=fn, args=(stop,), daemon=True) for fn in (publicar_pendientes, escuchar)]
    for thread in threads:
        thread.start()
    yield
    stop.set()
    for thread in threads:
        thread.join(timeout=5)

app = FastAPI(title='CampusBite', lifespan=lifespan)

@app.get('/salud')
def salud():
    with db() as conn:
        conn.execute('SELECT 1')
    return {'salud': 'ok', 'instancia': os.getenv('HOSTNAME')}

@app.post('/pedidos', status_code=201)
def crear(entrada: Entrada, response: Response, idempotency_key: str = Header(..., alias='Idempotency-Key', min_length=1)):
    with db() as conn:
        # El bloqueo compartido protege la misma clave entre todas las réplicas.
        conn.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))', (idempotency_key,))
        previo = conn.execute('SELECT * FROM pedidos WHERE clave=%s', (idempotency_key,)).fetchone()
        if previo:
            if previo['producto'] != entrada.producto or previo['cantidad'] != entrada.cantidad:
                raise HTTPException(422, 'La Idempotency-Key ya se usó con otro pedido')
            response.status_code = 200
            previo.pop('clave')
            return previo
        pedido = dict(id=str(uuid4()), producto=entrada.producto, cantidad=entrada.cantidad, estado='RECIBIDO')
        conn.execute('INSERT INTO pedidos VALUES (%s,%s,%s,%s,%s)',
                     (pedido['id'], idempotency_key, entrada.producto, entrada.cantidad, 'RECIBIDO'))
        evento = dict(eventId=str(uuid4()), pedidoId=pedido['id'], tipo='PedidoCreado', version=1,
                      producto=entrada.producto, cantidad=entrada.cantidad)
        conn.execute('INSERT INTO outbox(evento) VALUES (%s::jsonb)', (json.dumps(evento),))
    return pedido

@app.get('/pedidos/{pedido_id}/estado')
def estado(pedido_id: str):
    with db() as conn:
        pedido = conn.execute('SELECT id, producto, estado FROM pedidos WHERE id=%s', (pedido_id,)).fetchone()
    if not pedido:
        raise HTTPException(404, 'pedido no encontrado')
    return pedido
