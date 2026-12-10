<script setup lang="ts">
import { ref, onMounted, onUnmounted } from 'vue'
import { createClient } from 'graphql-ws'

const API_BASE_URL = 'http://localhost:8000'
const GRAPHQL_URL = `${API_BASE_URL}/graphql`
const GRAPHQL_WS_URL = GRAPHQL_URL.replace(/^http/, 'ws')

interface Produto {
  produto: string
  quantidade: number
}

interface Pedido {
  id: number
  produto: string
  status: string
  urlPagamento: string | null
}

interface Promocao {
  categoria: string
  mensagem: string
  recebidaEm: string
}

const PEDIDO_FIELDS = 'id produto status urlPagamento'

const produtos = ref<Produto[]>([])
const pedidos = ref<Pedido[]>([])
const categorias = ref<string[]>([])
const email = ref('')
const selecionadas = ref<string[]>([])
const mensagem = ref('')
const conectado = ref(false)
const promocoes = ref<Promocao[]>([])

// Pedidos cuja aba de pagamento já foi aberta
const abertos = new Set<number>()

// Cliente WebSocket (protocolo graphql-transport-ws) para as Subscriptions
const wsClient = createClient({
  url: GRAPHQL_WS_URL,
  retryAttempts: Infinity, // reconecta se o MS Principal reiniciar
  shouldRetry: () => true,
  on: {
    connected: () => (conectado.value = true),
    closed: () => (conectado.value = false),
  },
})
let cancelarPedidos: (() => void) | null = null

// Subscription de promocoes: uma por e-mail inscrito
let cancelarPromocoes: (() => void) | null = null
let emailAssinado: string | null = null
const inscritas = new Set<string>() // categorias inscritas para emailAssinado

// Cliente GraphQL: toda query/mutation e um POST no mesmo endpoint
const gql = async <T = any>(query: string, variables: Record<string, unknown> = {}): Promise<T> => {
  const response = await fetch(GRAPHQL_URL, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ query, variables }),
  })
  const body = await response.json()
  // Erros de GraphQL chegam com HTTP 200, no campo "errors"
  if (body.errors?.length) throw new Error(body.errors.map((e: any) => e.message).join('; '))
  if (!response.ok) throw new Error(`HTTP ${response.status}`)
  return body.data
}

const carregarProdutos = async () => {
  try {
    const data = await gql<{ produtos: Produto[] }>('query { produtos { produto quantidade } }')
    produtos.value = data.produtos
  } catch (err) {
    mensagem.value = `Erro ao listar produtos: ${(err as Error).message}`
  }
}

const comprar = async (produto: string) => {
  try {
    const data = await gql<{ criarPedido: Pedido }>(
      `mutation CriarPedido($produto: String!) { criarPedido(produto: $produto) { ${PEDIDO_FIELDS} } }`,
      { produto },
    )
    const pedido = data.criarPedido
    atualizarPedido(pedido)
    mensagem.value = `Pedido #${pedido.id} criado`
  } catch (err) {
    mensagem.value = `Erro ao criar pedido: ${(err as Error).message}`
  }
}

const abrirPagamento = (pedido: Pedido) => {
  if (!pedido.urlPagamento) return
  abertos.add(pedido.id)
  window.open(pedido.urlPagamento, '_blank')
}

const atualizarPedido = (pedido: Pedido) => {
  const i = pedidos.value.findIndex((p) => p.id === pedido.id)
  if (i >= 0) pedidos.value[i] = pedido
  else pedidos.value.push(pedido)
}

const assinarPedidos = () => {
  cancelarPedidos = wsClient.subscribe<{ pedidos: Pedido }>(
    { query: `subscription { pedidos { ${PEDIDO_FIELDS} } }` },
    {
      next: ({ data, errors }) => {
        if (errors?.length) {
          mensagem.value = `Erro na subscription: ${errors.map((e) => e.message).join('; ')}`
          return
        }
        if (!data) return
        const pedido = data.pedidos
        atualizarPedido(pedido)
        mensagem.value = `Pedido #${pedido.id}: ${pedido.status}`
        // Ao receber a URL do checkout, abre o pagamento em nova aba
        if (pedido.urlPagamento && !abertos.has(pedido.id)) abrirPagamento(pedido)
        carregarProdutos()
      },
      error: (err) => {
        conectado.value = false
        console.error('Subscription de pedidos falhou', err)
      },
      complete: () => {},
    },
  )
}

const pararPromocoes = () => {
  cancelarPromocoes?.()
  cancelarPromocoes = null
  emailAssinado = null
  inscritas.clear()
}

const assinarPromocoes = (alvo: string) => {
  if (emailAssinado === alvo) return
  pararPromocoes() // troca de e-mail: encerra a subscription anterior
  emailAssinado = alvo
  cancelarPromocoes = wsClient.subscribe<{ promocoes: Omit<Promocao, 'recebidaEm'> }>(
    {
      query: 'subscription Promocoes($email: String!) { promocoes(email: $email) { categoria mensagem } }',
      variables: { email: alvo },
    },
    {
      next: ({ data, errors }) => {
        if (errors?.length) {
          mensagem.value = `Erro na subscription: ${errors.map((e) => e.message).join('; ')}`
          return
        }
        if (!data) return
        const recebidaEm = new Date().toLocaleTimeString()
        promocoes.value.unshift({ ...data.promocoes, recebidaEm })
        mensagem.value = `Nova promoção (${data.promocoes.categoria}): ${data.promocoes.mensagem}`
      },
      error: (err) => console.error('Subscription de promocoes falhou', err),
      complete: () => {},
    },
  )
}

const interesse = async (acao: 'registrar' | 'cancelar') => {
  if (!email.value || selecionadas.value.length === 0) {
    mensagem.value = 'Informe o e-mail e ao menos uma categoria'
    return
  }
  try {
    const mutation = acao === 'registrar' ? 'registrarInteresse' : 'cancelarInteresse'
    await gql(
      `mutation Interesse($email: String!, $categorias: [String!]!) {
        ${mutation}(email: $email, categorias: $categorias)
      }`,
      { email: email.value, categorias: selecionadas.value },
    )
    mensagem.value = acao === 'registrar' ? 'Interesse registrado' : 'Interesse cancelado'

    if (acao === 'registrar') {
      assinarPromocoes(email.value)
      selecionadas.value.forEach((c) => inscritas.add(c))
    } else if (emailAssinado === email.value) {
      selecionadas.value.forEach((c) => inscritas.delete(c))
      // Sem nenhuma categoria inscrita, nao ha mais promocoes a receber
      if (inscritas.size === 0) pararPromocoes()
    }
  } catch (err) {
    mensagem.value = `Erro: ${(err as Error).message}`
  }
}

onMounted(async () => {
  assinarPedidos()
  carregarProdutos()
  try {
    // Uma unica query traz o estado inicial da tela
    const data = await gql<{ pedidos: Pedido[]; categorias: string[] }>(
      `query EstadoInicial { pedidos { ${PEDIDO_FIELDS} } categorias }`,
    )
    pedidos.value = data.pedidos
    pedidos.value.forEach((p) => p.urlPagamento && abertos.add(p.id))
    categorias.value = data.categorias
  } catch (err) {
    mensagem.value = `Erro ao conectar no gateway: ${(err as Error).message}`
  }
})

onUnmounted(() => {
  cancelarPedidos?.()
  pararPromocoes()
  wsClient.dispose()
})
</script>

<template>
  <div class="loja">
    <h1>E-commerce</h1>
    <p class="status">
      Tempo real (GraphQL WS): {{ conectado ? 'conectado' : 'desconectado' }}
      <span v-if="mensagem"> | {{ mensagem }}</span>
    </p>

    <section>
      <h2>Catálogo <button @click="carregarProdutos">↻</button></h2>
      <table>
        <tr><th>Produto</th><th>Estoque</th><th></th></tr>
        <tr v-for="p in produtos" :key="p.produto">
          <td>{{ p.produto }}</td>
          <td>{{ p.quantidade }}</td>
          <td><button @click="comprar(p.produto)">Comprar</button></td>
        </tr>
        <tr v-if="produtos.length === 0"><td colspan="3">Nenhum produto disponível</td></tr>
      </table>
    </section>

    <section>
      <h2>Meus pedidos</h2>
      <table>
        <tr><th>#</th><th>Produto</th><th>Status</th><th></th></tr>
        <tr v-for="p in pedidos" :key="p.id">
          <td>{{ p.id }}</td>
          <td>{{ p.produto }}</td>
          <td>{{ p.status }}</td>
          <td>
            <button v-if="p.urlPagamento && p.status === 'Estoque confirmado'" @click="abrirPagamento(p)">
              Pagar
            </button>
          </td>
        </tr>
        <tr v-if="pedidos.length === 0"><td colspan="4">Nenhum pedido</td></tr>
      </table>
    </section>

    <section>
      <h2>Promoções</h2>
      <input v-model="email" type="email" placeholder="seu@email.com" />
      <label v-for="c in categorias" :key="c">
        <input v-model="selecionadas" type="checkbox" :value="c" /> {{ c }}
      </label>
      <div>
        <button @click="interesse('registrar')">Inscrever</button>
        <button @click="interesse('cancelar')">Cancelar inscrição</button>
      </div>

      <h3>Promoções recebidas</h3>
      <table>
        <tr><th>Hora</th><th>Categoria</th><th>Promoção</th></tr>
        <tr v-for="(p, i) in promocoes" :key="i">
          <td>{{ p.recebidaEm }}</td>
          <td>{{ p.categoria }}</td>
          <td>{{ p.mensagem }}</td>
        </tr>
        <tr v-if="promocoes.length === 0"><td colspan="3">Nenhuma promoção recebida</td></tr>
      </table>
    </section>
  </div>
</template>

<style scoped>
.loja {
  max-width: 700px;
  margin: 0 auto;
}

section {
  margin-top: 1.5rem;
}

table {
  width: 100%;
  border-collapse: collapse;
}

th,
td {
  text-align: left;
  padding: 0.3rem;
  border-bottom: 1px solid #ccc;
}

button {
  margin: 0.2rem;
  cursor: pointer;
}

label {
  margin-left: 0.5rem;
}

.status {
  color: #888;
}
</style>
