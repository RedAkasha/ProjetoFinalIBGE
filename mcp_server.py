"""
Servidor MCP — PNAD Contínua (IBGE)
Expõe ferramentas de consulta aos dados curados para clientes de IA
(Claude Desktop, Cursor, etc.) via transporte stdio.

Notas de compatibilidade com Claude Desktop
-------------------------------------------
- O .env é carregado a partir da pasta deste arquivo (não depende do cwd
  com que o Claude Desktop inicia o processo).
- Variáveis passadas no bloco "env" do claude_desktop_config.json têm
  prioridade sobre o .env (load_dotenv não sobrescreve por padrão).
- TODO log vai para stderr. Em transporte stdio, o stdout é reservado para
  o protocolo JSON-RPC: qualquer print/log em stdout corromperia a conexão.
- A conexão com o MongoDB é criada de forma preguiçosa (lazy) e reutilizada
  durante todo o ciclo de vida do servidor.
"""
import os
import sys
import logging
from pathlib import Path

from dotenv import load_dotenv
from fastmcp import FastMCP
from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.server_api import ServerApi

# ---------------------------------------------------------------------------
# Configuração de ambiente e logging
# ---------------------------------------------------------------------------

# Carrega o .env que está NA MESMA PASTA deste arquivo, independentemente do
# diretório de trabalho usado pelo Claude Desktop para iniciar o processo.
load_dotenv(Path(__file__).resolve().parent / ".env")

# Em stdio, logs JAMAIS podem ir para stdout — apenas stderr.
logging.basicConfig(
    level=logging.INFO,
    stream=sys.stderr,
    format="%(asctime)s - %(levelname)s - %(name)s - %(message)s",
)
logger = logging.getLogger("ibge-pnad-mcp")

# ---------------------------------------------------------------------------
# Conexão MongoDB (singleton preguiçoso, reutilizado entre chamadas)
# ---------------------------------------------------------------------------

_client: MongoClient | None = None


def _get_client() -> MongoClient:
    """Cria (uma única vez) e retorna o MongoClient compartilhado."""
    global _client
    if _client is None:
        user = os.getenv("DB_USER", "").strip()
        password = os.getenv("DB_PASSWORD", "").strip()
        host = os.getenv("DB_HOST", "").strip().rstrip("/")

        missing = [
            k for k, v in {"DB_USER": user, "DB_PASSWORD": password, "DB_HOST": host}.items()
            if not v
        ]
        if missing:
            raise EnvironmentError(
                f"Variáveis de ambiente ausentes: {', '.join(missing)}. "
                "Defina-as no arquivo .env (ao lado de mcp_server.py) ou no "
                "bloco 'env' do claude_desktop_config.json."
            )

        uri = f"mongodb+srv://{user}:{password}@{host}/?retryWrites=true&w=majority"
        _client = MongoClient(
            uri,
            server_api=ServerApi("1"),
            serverSelectionTimeoutMS=8_000,
        )
        logger.info("Conexão MongoDB inicializada (host=%s).", host)
    return _client


def _get_collection(
    db_name: str = "ibge", collection_name: str = "pnad_continua"
) -> Collection:
    return _get_client()[db_name][collection_name]


# ---------------------------------------------------------------------------
# Servidor MCP
# ---------------------------------------------------------------------------

mcp = FastMCP("ibge-pnad-continua")

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_VARIAVEIS_VALIDAS = {
    "desocupacao":   "Taxa de desocupação",
    "participacao":  "Taxa de participação na força de trabalho",
    "informalidade": "Taxa de informalidade",
}

_SEXO_VALIDO = {"total": "Total", "homens": "Homens", "mulheres": "Mulheres"}

_UFS_VALIDAS = {
    "AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA",
    "MG", "MS", "MT", "PA", "PB", "PE", "PI", "PR", "RJ", "RN",
    "RO", "RR", "RS", "SC", "SE", "SP", "TO",
}


def _build_projection() -> dict:
    return {
        "_id": 0,
        "periodo": 1, "label": 1, "ano": 1, "trimestre": 1,
        "taxa": 1, "unidade": 1,
        "uf_sigla": 1, "uf_nome": 1,
        "variavel": 1, "categoria_sexo": 1,
    }


# ---------------------------------------------------------------------------
# Tools
# ---------------------------------------------------------------------------

@mcp.tool()
def consultar_indicador(
    variavel: str = "desocupacao",
    uf: str = "PE",
    sexo: str = "total",
    ano_inicio: int = 2012,
    ano_fim: int = 2025,
) -> list[dict]:
    """
    Consulta a série histórica de um indicador do mercado de trabalho para
    uma UF específica, com filtro de sexo e intervalo de anos.

    Parâmetros
    ----------
    variavel : str
        'desocupacao' | 'participacao' | 'informalidade'.
    uf : str
        Sigla da Unidade Federativa (ex: 'PE', 'SP', 'RJ'). Padrão: 'PE'.
    sexo : str
        'total' | 'homens' | 'mulheres'. Padrão: 'total'.
    ano_inicio : int
        Ano inicial do intervalo (padrão: 2012).
    ano_fim : int
        Ano final do intervalo (padrão: 2025).

    Retorna
    -------
    Lista de registros trimestrais com: periodo, label, ano, trimestre,
    taxa, unidade, uf_sigla, uf_nome, variavel, categoria_sexo.
    """
    variavel_lower = variavel.strip().lower()
    if variavel_lower not in _VARIAVEIS_VALIDAS:
        raise ValueError(
            f"Variável inválida: '{variavel}'. Use: {list(_VARIAVEIS_VALIDAS.keys())}"
        )

    uf_upper = uf.strip().upper()
    if uf_upper not in _UFS_VALIDAS:
        raise ValueError(f"UF inválida: '{uf}'. Use a sigla oficial (ex: 'PE').")

    sexo_lower = sexo.strip().lower()
    if sexo_lower not in _SEXO_VALIDO:
        raise ValueError(f"Sexo inválido: '{sexo}'. Use: {list(_SEXO_VALIDO.keys())}")

    nome_variavel = _VARIAVEIS_VALIDAS[variavel_lower]
    nome_sexo = _SEXO_VALIDO[sexo_lower]

    col = _get_collection()
    cursor = col.find(
        {
            "variavel":       nome_variavel,
            "uf_sigla":       uf_upper,
            "categoria_sexo": nome_sexo,
            "ano":            {"$gte": ano_inicio, "$lte": ano_fim},
        },
        _build_projection(),
    ).sort("periodo", 1)
    return list(cursor)


@mcp.tool()
def comparar_por_sexo(
    variavel: str = "desocupacao",
    uf: str = "PE",
    ano_inicio: int = 2012,
    ano_fim: int = 2025,
) -> dict[str, list[dict]]:
    """
    Retorna a série histórica de um indicador para uma UF comparando
    Total, Homens e Mulheres lado a lado.

    Parâmetros
    ----------
    variavel : str
        'desocupacao' | 'participacao' | 'informalidade'.
    uf : str
        Sigla da UF (ex: 'SP').
    ano_inicio : int
        Ano inicial (padrão: 2012).
    ano_fim : int
        Ano final (padrão: 2025).

    Retorna
    -------
    Dicionário {'total': [...], 'homens': [...], 'mulheres': [...]}.
    """
    variavel_lower = variavel.strip().lower()
    if variavel_lower not in _VARIAVEIS_VALIDAS:
        raise ValueError(
            f"Variável inválida: '{variavel}'. Use: {list(_VARIAVEIS_VALIDAS.keys())}"
        )

    uf_upper = uf.strip().upper()
    if uf_upper not in _UFS_VALIDAS:
        raise ValueError(f"UF inválida: '{uf}'.")

    nome_variavel = _VARIAVEIS_VALIDAS[variavel_lower]

    col = _get_collection()
    cursor = col.find(
        {
            "variavel":       nome_variavel,
            "uf_sigla":       uf_upper,
            "categoria_sexo": {"$in": ["Total", "Homens", "Mulheres"]},
            "ano":            {"$gte": ano_inicio, "$lte": ano_fim},
        },
        _build_projection(),
    ).sort([("categoria_sexo", 1), ("periodo", 1)])

    resultado: dict[str, list] = {"total": [], "homens": [], "mulheres": []}
    mapa = {"Total": "total", "Homens": "homens", "Mulheres": "mulheres"}
    for doc in cursor:
        chave = mapa.get(doc["categoria_sexo"])
        if chave:
            resultado[chave].append(doc)
    return resultado


@mcp.tool()
def comparar_ufs(
    variavel: str = "desocupacao",
    ufs: list[str] | None = None,
    sexo: str = "total",
    ano_inicio: int = 2020,
    ano_fim: int = 2025,
) -> dict[str, list[dict]]:
    """
    Compara um indicador entre múltiplas UFs para o mesmo sexo e período.

    Parâmetros
    ----------
    variavel : str
        'desocupacao' | 'participacao' | 'informalidade'.
    ufs : list[str] | None
        Lista de siglas (ex: ['PE', 'SP', 'RJ']). Se None, todas as UFs.
    sexo : str
        'total' | 'homens' | 'mulheres'.
    ano_inicio : int
        Ano inicial (padrão: 2020).
    ano_fim : int
        Ano final (padrão: 2025).

    Retorna
    -------
    Dicionário {'UF_SIGLA': [...]} com listas de registros trimestrais.
    """
    variavel_lower = variavel.strip().lower()
    if variavel_lower not in _VARIAVEIS_VALIDAS:
        raise ValueError(
            f"Variável inválida: '{variavel}'. Use: {list(_VARIAVEIS_VALIDAS.keys())}"
        )

    sexo_lower = sexo.strip().lower()
    if sexo_lower not in _SEXO_VALIDO:
        raise ValueError(f"Sexo inválido: '{sexo}'.")

    nome_variavel = _VARIAVEIS_VALIDAS[variavel_lower]
    nome_sexo = _SEXO_VALIDO[sexo_lower]

    ufs_filtro = [u.upper() for u in ufs] if ufs else None
    if ufs_filtro:
        invalidas = [u for u in ufs_filtro if u not in _UFS_VALIDAS]
        if invalidas:
            raise ValueError(f"UFs inválidas: {invalidas}")

    filtro: dict = {
        "variavel":       nome_variavel,
        "categoria_sexo": nome_sexo,
        "ano":            {"$gte": ano_inicio, "$lte": ano_fim},
    }
    if ufs_filtro:
        filtro["uf_sigla"] = {"$in": ufs_filtro}

    col = _get_collection()
    cursor = col.find(filtro, _build_projection()).sort(
        [("uf_sigla", 1), ("periodo", 1)]
    )

    resultado: dict[str, list] = {}
    for doc in cursor:
        resultado.setdefault(doc["uf_sigla"], []).append(doc)
    return resultado


@mcp.tool()
def buscar_por_periodo(
    variavel: str = "desocupacao",
    periodo: str = "202501",
    sexo: str = "total",
) -> list[dict]:
    """
    Retorna o valor de um indicador para todas as UFs em um trimestre
    específico (ordenado do maior para o menor). Útil para ranquear estados.

    Parâmetros
    ----------
    variavel : str
        'desocupacao' | 'participacao' | 'informalidade'.
    periodo : str
        Código YYYYTT (ex: '202501' = 1º Trim/2025).
    sexo : str
        'total' | 'homens' | 'mulheres'.

    Retorna
    -------
    Lista de registros ordenados pela taxa (decrescente), um por UF.
    """
    variavel_lower = variavel.strip().lower()
    if variavel_lower not in _VARIAVEIS_VALIDAS:
        raise ValueError(
            f"Variável inválida: '{variavel}'. Use: {list(_VARIAVEIS_VALIDAS.keys())}"
        )

    if len(periodo) != 6 or not periodo.isdigit() or int(periodo[4:]) not in (1, 2, 3, 4):
        raise ValueError(
            f"Período inválido: '{periodo}'. "
            "Use o formato YYYYTT onde TT ∈ {01,02,03,04} (ex: '202501')."
        )

    sexo_lower = sexo.strip().lower()
    if sexo_lower not in _SEXO_VALIDO:
        raise ValueError(f"Sexo inválido: '{sexo}'.")

    nome_variavel = _VARIAVEIS_VALIDAS[variavel_lower]
    nome_sexo = _SEXO_VALIDO[sexo_lower]

    col = _get_collection()
    cursor = col.find(
        {
            "variavel":       nome_variavel,
            "periodo":        periodo,
            "categoria_sexo": nome_sexo,
        },
        _build_projection(),
    ).sort("taxa", -1)
    return list(cursor)


@mcp.tool()
def listar_opcoes() -> dict:
    """
    Retorna as opções válidas para filtros: variáveis, UFs e categorias de
    sexo. Use antes das outras tools para confirmar os valores aceitos.

    Retorna
    -------
    Dicionário com 'variaveis', 'ufs', 'sexo' e 'formato_periodo'.
    """
    return {
        "variaveis": list(_VARIAVEIS_VALIDAS.keys()),
        "ufs": sorted(_UFS_VALIDAS),
        "sexo": list(_SEXO_VALIDO.keys()),
        "formato_periodo": "YYYYTT onde TT ∈ {01,02,03,04} (ex: '202501' = 1º Trim/2025)",
    }


# ---------------------------------------------------------------------------
# Ponto de entrada — transporte stdio (usado pelo Claude Desktop)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logger.info("Iniciando servidor MCP 'ibge-pnad-continua' (stdio)...")
    mcp.run(transport="stdio")
