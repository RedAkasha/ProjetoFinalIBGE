"""
Interface conversacional Streamlit — PNAD Contínua (IBGE)
Consulta dados curados de mercado de trabalho via GPT-4o mini + MCP.
"""
import json
import os
import asyncio
import streamlit as st
from openai import OpenAI
from fastmcp import Client
from mcp_server import mcp
from dotenv import load_dotenv

load_dotenv()

openai_client = OpenAI(api_key=os.getenv("OPENAI_API_KEY"))


# ---------------------------------------------------------------------------
# Helpers assíncronos (compatíveis com o event loop do Streamlit)
# ---------------------------------------------------------------------------

def run_async(coro):
    """Executa corrotina em thread separada para não conflitar com o
    event loop do Streamlit."""
    with __import__("concurrent.futures",
                    fromlist=["ThreadPoolExecutor"]).ThreadPoolExecutor() as pool:
        return pool.submit(asyncio.run, coro).result()


async def _list_tools():
    async with Client(mcp) as client:
        return await client.list_tools()


async def _call_tool(name: str, args: dict):
    async with Client(mcp) as client:
        return await client.call_tool(name, args)


def to_openai_tool(t) -> dict:
    return {
        "type": "function",
        "function": {
            "name": t.name,
            "description": t.description or "",
            "parameters": t.inputSchema,
        },
    }


# ---------------------------------------------------------------------------
# System prompt
# ---------------------------------------------------------------------------

SYSTEM_PROMPT = """Você é um analista de mercado de trabalho especializado nos
dados da PNAD Contínua Trimestral do IBGE para todos os estados brasileiros.

## Tools disponíveis

- **listar_opcoes**: retorna os valores válidos para variável, UF e sexo.
  Use SEMPRE como primeira chamada se o usuário não especificou os parâmetros.

- **consultar_indicador**: série histórica de uma variável para UF + sexo.
  - `variavel`: 'desocupacao', 'participacao' ou 'informalidade'
  - `uf`: sigla da UF (ex: 'PE', 'SP')
  - `sexo`: 'total', 'homens' ou 'mulheres'
  - `ano_inicio`, `ano_fim`: intervalo de anos

- **comparar_por_sexo**: compara Total × Homens × Mulheres para uma UF.
  - Use quando pedir comparação de gênero.

- **comparar_ufs**: compara múltiplos estados para um mesmo indicador.
  - `ufs`: lista de siglas (ex: ['PE', 'SP', 'RJ'])
  - Use quando o usuário quiser ranking ou comparação entre estados.

- **buscar_por_periodo**: snapshot de um trimestre específico para todas as UFs.
  - `periodo`: formato YYYYTT (ex: '202501' = 1º Trim/2025)
  - Útil para perguntas como "quais estados tinham maior desocupação em X?"

## Formatação das respostas

- Use o campo `label` para referenciar períodos (ex: "No 1º Trim/2025...").
- Expresse taxas com uma casa decimal e símbolo % (ex: "14,2%").
- Em comparações entre sexos, destaque diferenças relevantes.
- Para comparações entre UFs, apresente em tabela quando mais de 4 estados.
- Indique tendências de alta ou queda quando a série histórica permitir.
- Se não encontrar dados, informe claramente e sugira ajustar os parâmetros.

## Escopo dos dados

- Pesquisa: PNAD Contínua Trimestral (IBGE)
- Variáveis: Taxa de desocupação · Taxa de participação · Taxa de informalidade
- Período: 2012 a 2025 (granularidade trimestral)
- Localidade: todos os 27 estados brasileiros (26 UFs + DF)
- Categorias: Total, Homens, Mulheres
"""


# ---------------------------------------------------------------------------
# Função de chat com suporte a múltiplas chamadas de tool
# ---------------------------------------------------------------------------

def chat(pergunta: str, historico: list[dict]) -> str:
    mcp_tools = run_async(_list_tools())
    openai_tools = [to_openai_tool(t) for t in mcp_tools]

    messages = [{"role": "system", "content": SYSTEM_PROMPT}]
    messages.extend(historico)
    messages.append({"role": "user", "content": pergunta})

    # Loop de agentic tool use
    for _ in range(5):  # máximo de 5 rodadas de tool calls
        response = openai_client.chat.completions.create(
            model="gpt-4o-mini",
            messages=messages,
            tools=openai_tools,
        )

        msg = response.choices[0].message
        messages.append(msg)

        if not msg.tool_calls:
            break

        for tc in msg.tool_calls:
            resultado = run_async(
                _call_tool(tc.function.name, json.loads(tc.function.arguments))
            )
            content = (
                resultado.content[0].text
                if resultado and resultado.content
                else "sem resultado"
            )
            messages.append({
                "role": "tool",
                "tool_call_id": tc.id,
                "content": content,
            })

    return msg.content


# ---------------------------------------------------------------------------
# Interface Streamlit
# ---------------------------------------------------------------------------

st.set_page_config(
    page_title="PNAD Contínua — Mercado de Trabalho",
    page_icon="📊",
    layout="centered",
)

st.title("📊 Mercado de Trabalho no Brasil — IBGE")
st.caption(
    "PNAD Contínua Trimestral · 2012–2025 · Desocupação · Participação · Informalidade"
)

# Inicializar histórico na sessão
if "historico" not in st.session_state:
    st.session_state.historico = []
if "mensagens_ui" not in st.session_state:
    st.session_state.mensagens_ui = []

# Exibir histórico de mensagens
for msg in st.session_state.mensagens_ui:
    with st.chat_message(msg["role"]):
        st.write(msg["content"])

# Input de chat
pergunta = st.chat_input(
    "Ex: Compare a taxa de desocupação de PE, SP e RJ em 2023"
)

if pergunta:
    # Exibir mensagem do usuário
    with st.chat_message("user"):
        st.write(pergunta)
    st.session_state.mensagens_ui.append({"role": "user", "content": pergunta})

    # Gerar resposta
    with st.chat_message("assistant"):
        with st.spinner("Consultando dados..."):
            resposta = chat(pergunta, st.session_state.historico)
        st.write(resposta)

    st.session_state.mensagens_ui.append({"role": "assistant", "content": resposta})

    # Atualizar histórico para o LLM (apenas user + assistant, sem mensagens de tool)
    st.session_state.historico.append({"role": "user", "content": pergunta})
    st.session_state.historico.append({"role": "assistant", "content": resposta})

    # Limitar histórico a últimas 10 trocas para não explodir o context window
    if len(st.session_state.historico) > 20:
        st.session_state.historico = st.session_state.historico[-20:]

# Botão para limpar histórico
if st.session_state.mensagens_ui:
    if st.button("🗑️ Limpar conversa", type="secondary"):
        st.session_state.historico = []
        st.session_state.mensagens_ui = []
        st.rerun()
