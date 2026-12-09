# E-commerce com microsserviços (Avaliação 4)

## Dependências

Backend (Python):

```bash
pip install fastapi uvicorn "strawberry-graphql[fastapi]" pika requests pycryptodome resend python-dotenv
```

Frontend (Node):

```bash
cd frontend
npm install
```

## Ordem de execução

Todos os comandos de backend devem ser executados de dentro de `backend/`, cada um em um terminal separado.

### 1. RabbitMQ

```bash
cd backend
docker-compose up -d
```

Painel de administração: http://localhost:15672 (guest/guest).

### 2. Microsserviços

Cada serviço que publica eventos gera sua chave pública (`*.pem`) em `backend/` ao iniciar.
Suba todos os serviços antes de fazer pedidos pelo frontend.

MS Principal / API Gateway (porta 8000):

```bash
python3 -m uvicorn principal.main:app --port 8000
```

MS Estoque (porta 8003, GraphQL):

```bash
python3 -m uvicorn estoque.main:app --port 8003
```

Mock de pagamento (porta 8001):

```bash
python3 -m uvicorn payment_api.main:app --reload --port 8001
```

MS Pagamento (porta 8002):

```bash
python3 -m uvicorn pagamento.main:app --reload --port 8002
```

MS Entrega:

```bash
python3 -m entrega.main
```

MS Promoções:

```bash
python3 -m promocoes.promote
```

### 3. Frontend

```bash
cd frontend
npm run dev
```