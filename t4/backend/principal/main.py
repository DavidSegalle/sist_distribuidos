#!/usr/bin/env python
import pika
import json
import asyncio
from typing import AsyncGenerator
from threading import Thread, Lock
from contextlib import asynccontextmanager
import os

import requests
import strawberry
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from strawberry.fastapi import GraphQLRouter

from key_manager.generate_keys import KeyManager

EXCHANGE = "ecommerce"
ESTOQUE_GRAPHQL_URL = "http://localhost:8003/graphql"

PRODUTOS_DISPONIVEIS_QUERY = """
query ProdutosDisponiveis {
  produtosDisponiveis {
    produto
    quantidade
  }
}
"""


class EstoqueIndisponivel(Exception):
    pass


def consultar_estoque():
    """Cliente GraphQL do MS Estoque: retorna os produtos disponiveis."""
    try:
        response = requests.post(
            ESTOQUE_GRAPHQL_URL,
            json={"query": PRODUTOS_DISPONIVEIS_QUERY},
            timeout=5,
        )
        response.raise_for_status()
        body = response.json()
    except (requests.RequestException, ValueError) as e:
        raise EstoqueIndisponivel(f"MS Estoque indisponivel: {e}")

    if body.get("errors"):
        mensagens = "; ".join(err.get("message", "?") for err in body["errors"])
        raise EstoqueIndisponivel(f"Erro GraphQL no MS Estoque: {mensagens}")

    return body["data"]["produtosDisponiveis"]

PRODUCTS = [
    "Suco de Laranja", "Suco de Maçã", "Suco de Uva",
    "Arayes", "Feijoada", "Oniguiri", "Lamen",
    "Rum", "Vodka"
]

CATEGORIAS = ["A", "B", "C"]

class Status():
    requested = "Pedido criado"
    estoque_ok = "Estoque confirmado"
    indisponivel = "Estoque indisponivel"
    aprovado = "Pagamento aprovado"
    recusado = "Pagamento recusado"
    enviado = "Pedido enviado"

class Principal:

    def __init__(self, loop):

        self.key_manager = KeyManager("principal")

        self.loop = loop

        self.pedidos = {}
        self.pedidos_lock = Lock()

        self.assinantes_pedidos: set[asyncio.Queue] = set()
        # Uma fila por cliente inscrito na subscription de promocoes
        self.assinantes_promocoes: set[asyncio.Queue] = set()

        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host='localhost', heartbeat=0))
        self.channel = self.connection.channel()
        self.publish_lock = Lock()

        self.channel.exchange_declare(exchange=EXCHANGE, exchange_type='direct')

        consumer_connection = pika.BlockingConnection(
            pika.ConnectionParameters(host='localhost'))
        self.consumer_channel = consumer_connection.channel()

        self.consumer_channel.exchange_declare(exchange=EXCHANGE, exchange_type='direct')

        estoque_ok = self.consumer_channel.queue_declare(queue='', exclusive=True)
        self.estoque_ok_queue = estoque_ok.method.queue

        estoque_indisponivel = self.consumer_channel.queue_declare(queue='', exclusive=True)
        self.estoque_indisponivel_queue = estoque_indisponivel.method.queue

        pagamento_url = self.consumer_channel.queue_declare(queue='', exclusive=True)
        self.pagamento_url_queue = pagamento_url.method.queue

        pagamento_aprovado = self.consumer_channel.queue_declare(queue='', exclusive=True)
        self.pagamento_aprovado_queue = pagamento_aprovado.method.queue

        pagamento_reprovado = self.consumer_channel.queue_declare(queue='', exclusive=True)
        self.pagamento_reprovado_queue = pagamento_reprovado.method.queue

        pedido_enviado = self.consumer_channel.queue_declare(queue='', exclusive=True)
        self.pedido_enviado_queue = pedido_enviado.method.queue

        promocao_gerada = self.consumer_channel.queue_declare(queue='', exclusive=True)
        self.promocao_gerada_queue = promocao_gerada.method.queue

        self.consumer_channel.queue_bind(exchange=EXCHANGE, queue=self.estoque_ok_queue,
                   routing_key="pedido.estoque_ok")
        self.consumer_channel.queue_bind(exchange=EXCHANGE, queue=self.estoque_indisponivel_queue,
                   routing_key="estoque.indisponivel")
        self.consumer_channel.queue_bind(exchange=EXCHANGE, queue=self.pagamento_url_queue,
                   routing_key="pagamento.url")
        self.consumer_channel.queue_bind(exchange=EXCHANGE, queue=self.pagamento_aprovado_queue,
                   routing_key="pagamento.aprovado")
        self.consumer_channel.queue_bind(exchange=EXCHANGE, queue=self.pagamento_reprovado_queue,
                   routing_key="pagamento.reprovado")
        self.consumer_channel.queue_bind(exchange=EXCHANGE, queue=self.pedido_enviado_queue,
                   routing_key="pedido.enviado")
        self.consumer_channel.queue_bind(exchange=EXCHANGE, queue=self.promocao_gerada_queue,
                   routing_key="promocao.gerada")

    def verify(self, body, publisher):
        info = json.loads(body)
        if self.key_manager.check_signature(str(info["id"]) + info["message"], info["signature"], publisher):
            return info
        print(" [x] Falsified signature, ignoring")
        return None

    def estoque_ok_callback(self, ch, method, properties, body):
        info = self.verify(body, "estoque")
        if info:
            self.update_pedido(info["id"], status=Status.estoque_ok)

    def estoque_indisponivel_callback(self, ch, method, properties, body):
        info = self.verify(body, "estoque")
        if info:
            self.update_pedido(info["id"], status=Status.indisponivel)
            self.publish("pedido.excluido", info["id"], info["message"])

    def pagamento_url_callback(self, ch, method, properties, body):
        print(
            f"pagamento.url received: "
            f"delivery_tag={method.delivery_tag}, "
            f"consumer_tag={method.consumer_tag}, "
            f"queue={self.pagamento_url_queue}, "
            f"body={body!r}"
        )
        info = self.verify(body, "pagamento")
        if info:
            self.update_pedido(info["id"], url_pagamento=info["message"])

    def pagamento_aprovado_callback(self, ch, method, properties, body):
        info = self.verify(body, "pagamento")
        if info:
            self.update_pedido(info["id"], status=Status.aprovado)

    def pagamento_reprovado_callback(self, ch, method, properties, body):
        info = self.verify(body, "pagamento")
        if info:
            pedido = self.update_pedido(info["id"], status=Status.recusado)
            if pedido:
                self.publish("pedido.excluido", pedido["id"], pedido["produto"])

    def pedido_enviado_callback(self, ch, method, properties, body):
        info = self.verify(body, "entrega")
        if info:
            self.update_pedido(info["id"], status=Status.enviado)

    def promocao_gerada_callback(self, ch, method, properties, body):
        info = self.verify(body, "promocoes")
        if info:
            promocao = json.loads(info["message"])
            print(f" [x] Promocao {promocao['categoria']}: {promocao['mensagem']} "
                  f"-> {promocao['destinatarios']}")
            self.loop.call_soon_threadsafe(self.dispatch_promocao, promocao)

    def update_pedido(self, id, **fields):
        with self.pedidos_lock:
            pedido = self.pedidos.get(str(id))
            if pedido is None:
                print(f" [x] Unknown order {id}, ignoring")
                return None
            pedido.update(fields)
            pedido = dict(pedido)

        print(f" [x] Order {pedido['id']}: {pedido['status']}")
        self.notify(pedido)
        return pedido

    def criar_pedido(self, produto):
        with self.pedidos_lock:
            id = len(self.pedidos)
            pedido = {"id": id, "produto": produto,
                      "status": Status.requested, "url_pagamento": None}
            self.pedidos[str(id)] = pedido
            pedido = dict(pedido)

        self.publish("pedido.criado", id, produto)
        return pedido

    def listar_pedidos(self):
        with self.pedidos_lock:
            return [dict(p) for p in self.pedidos.values()]

    # GraphQL Subscription (broadcast)

    def notify(self, pedido):
        self.loop.call_soon_threadsafe(self.dispatch, pedido)

    def dispatch(self, pedido):
        for fila in self.assinantes_pedidos:
            fila.put_nowait(dict(pedido))

    def subscribe(self):
        fila = asyncio.Queue()
        self.assinantes_pedidos.add(fila)
        return fila

    def unsubscribe(self, fila):
        self.assinantes_pedidos.discard(fila)

    def dispatch_promocao(self, promocao):
        # Roda no event loop: cada assinante filtra pelo proprio e-mail
        for fila in self.assinantes_promocoes:
            fila.put_nowait(dict(promocao))

    def subscribe_promocoes(self):
        fila = asyncio.Queue()
        self.assinantes_promocoes.add(fila)
        return fila

    def unsubscribe_promocoes(self, fila):
        self.assinantes_promocoes.discard(fila)

    # RABITMQ

    def consume(self):
        self.consumer_channel.basic_consume(
            queue=self.estoque_ok_queue, on_message_callback=self.estoque_ok_callback, auto_ack=True)
        self.consumer_channel.basic_consume(
            queue=self.estoque_indisponivel_queue, on_message_callback=self.estoque_indisponivel_callback, auto_ack=True)
        self.consumer_channel.basic_consume(
            queue=self.pagamento_url_queue, on_message_callback=self.pagamento_url_callback, auto_ack=True)
        self.consumer_channel.basic_consume(
            queue=self.pagamento_aprovado_queue, on_message_callback=self.pagamento_aprovado_callback, auto_ack=True)
        self.consumer_channel.basic_consume(
            queue=self.pagamento_reprovado_queue, on_message_callback=self.pagamento_reprovado_callback, auto_ack=True)
        self.consumer_channel.basic_consume(
            queue=self.pedido_enviado_queue, on_message_callback=self.pedido_enviado_callback, auto_ack=True)
        self.consumer_channel.basic_consume(
            queue=self.promocao_gerada_queue, on_message_callback=self.promocao_gerada_callback, auto_ack=True)
        print("Started consuming")
        self.consumer_channel.start_consuming()

    def publish(self, key, id, message):
        # Message deve possuir as informações do pedido
        signature = self.key_manager.sign(str(id) + message)

        signed_message = {"id": id, "message": message, "signature": signature}

        with self.publish_lock:
            self.channel.basic_publish(
            exchange=EXCHANGE, routing_key=key, body=json.dumps(signed_message))


principal = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global principal

    principal = Principal(asyncio.get_running_loop())

    rabbitmq_thread = Thread(
        target=principal.consume,
        daemon=True
    )
    rabbitmq_thread.start()

    yield


# GraphQL

@strawberry.type
class Produto:
    produto: str
    quantidade: int


@strawberry.type
class Pedido:
    id: int
    produto: str
    status: str
    url_pagamento: str | None


@strawberry.type
class Promocao:
    categoria: str
    mensagem: str


def validar_categorias(categorias: list[str]):
    invalidas = [c for c in categorias if c not in CATEGORIAS]
    if invalidas:
        raise ValueError(f"Categorias inválidas: {invalidas}")


def publicar_interesse(acao: str, email: str, categorias: list[str]):
    message = json.dumps({"acao": acao, "email": email, "categorias": categorias})
    principal.publish("interesse.promocao", email, message)


@strawberry.type
class Query:
    @strawberry.field(description="Produtos disponiveis em estoque")
    async def produtos(self) -> list[Produto]:
        produtos = await asyncio.to_thread(consultar_estoque)
        return [Produto(**p) for p in produtos]

    @strawberry.field(description="Pedidos ja criados")
    def pedidos(self) -> list[Pedido]:
        return [Pedido(**p) for p in principal.listar_pedidos()]

    @strawberry.field(description="Categorias de promocao disponiveis")
    def categorias(self) -> list[str]:
        return CATEGORIAS


@strawberry.type
class Mutation:
    @strawberry.mutation(description="Cria um pedido e publica pedido.criado")
    def criar_pedido(self, produto: str) -> Pedido:
        if produto not in PRODUCTS:
            raise ValueError("Produto não existe")
        return Pedido(**principal.criar_pedido(produto))

    @strawberry.mutation(description="Registra interesse em promocoes das categorias")
    def registrar_interesse(self, email: str, categorias: list[str]) -> bool:
        validar_categorias(categorias)
        publicar_interesse("registrar", email, categorias)
        return True

    @strawberry.mutation(description="Cancela interesse em promocoes das categorias")
    def cancelar_interesse(self, email: str, categorias: list[str]) -> bool:
        validar_categorias(categorias)
        publicar_interesse("cancelar", email, categorias)
        return True


@strawberry.type
class Subscription:
    @strawberry.subscription(description="Notifica cada mudanca de estado dos pedidos")
    async def pedidos(self) -> AsyncGenerator[Pedido, None]:
        fila = principal.subscribe()
        try:
            while True:
                pedido = await fila.get()
                yield Pedido(**pedido)
        finally:
            principal.unsubscribe(fila)

    @strawberry.subscription(description="Notifica novas promocoes das categorias em que o e-mail esta inscrito")
    async def promocoes(self, email: str) -> AsyncGenerator[Promocao, None]:
        fila = principal.subscribe_promocoes()
        try:
            while True:
                promocao = await fila.get()
                # MS Promocoes envia a lista de inscritos da categoria
                if email in promocao["destinatarios"]:
                    yield Promocao(categoria=promocao["categoria"], mensagem=promocao["mensagem"])
        finally:
            principal.unsubscribe_promocoes(fila)


schema = strawberry.Schema(query=Query, mutation=Mutation, subscription=Subscription)

app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(GraphQLRouter(schema), prefix="/graphql")

