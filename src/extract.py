import logging
import time
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constantes IBGE
# ---------------------------------------------------------------------------

# Agregado da PNAD Contínua Trimestral
AGREGADO_ID = 4093

# Mapeamento variável → (id_variavel, nome_legível)
VARIAVEIS = {
    "desocupacao":    (4099, "Taxa de desocupação"),
    "participacao":   (4100, "Taxa de participação na força de trabalho"),
    "informalidade":  (9173, "Taxa de informalidade"),
}

# Categorias de sexo: classificação 2, categorias Total/Homens/Mulheres
CATEGORIAS_SEXO = "2[6794,4,5]"

# Todos os períodos trimestrais disponíveis (2012T1 → 2025T4)
_ANOS = range(2012, 2026)
_TRIMS = ["01", "02", "03", "04"]
PERIODOS_STR = "|".join(f"{ano}{t}" for ano in _ANOS for t in _TRIMS)

# Códigos IBGE das 27 UFs (26 estados + DF)
UFS = {
    "AC": 12, "AL": 27, "AM": 13, "AP": 16, "BA": 29,
    "CE": 23, "DF": 53, "ES": 32, "GO": 52, "MA": 21,
    "MG": 31, "MS": 50, "MT": 51, "PA": 15, "PB": 25,
    "PE": 26, "PI": 22, "PR": 41, "RJ": 33, "RN": 24,
    "RO": 11, "RR": 14, "RS": 43, "SC": 42, "SE": 28,
    "SP": 35, "TO": 17,
}

BASE_URL = (
    f"https://servicodados.ibge.gov.br/api/v3/agregados/{AGREGADO_ID}"
    f"/periodos/{PERIODOS_STR}/variaveis"
)

# ---------------------------------------------------------------------------
# Session com retry automático
# ---------------------------------------------------------------------------

def _build_session(retries: int = 3, backoff: float = 1.0) -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=retries,
        read=retries,
        connect=retries,
        backoff_factor=backoff,
        status_forcelist=[429, 500, 502, 503, 504],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


# ---------------------------------------------------------------------------
# Classe Extract
# ---------------------------------------------------------------------------

class Extract:
    """
    Extrai dados da PNAD Contínua Trimestral do IBGE para múltiplas variáveis,
    UFs e categorias de sexo.

    Parâmetros
    ----------
    ufs : list[str] | None
        Siglas das UFs a consultar. Se None, consulta todas as 27 UFs.
    variaveis : list[str] | None
        Chaves do dicionário VARIAVEIS a consultar.
        Se None, consulta as três variáveis padrão.
    batch_size : int
        Número de UFs por chamada à API (máximo recomendado: 5).
    delay_between_batches : float
        Segundos de espera entre lotes para não sobrecarregar a API.
    """

    def __init__(
        self,
        ufs: list[str] | None = None,
        variaveis: list[str] | None = None,
        batch_size: int = 5,
        delay_between_batches: float = 0.5,
    ):
        self._ufs = ufs or list(UFS.keys())
        self._variaveis = variaveis or list(VARIAVEIS.keys())
        self._batch_size = batch_size
        self._delay = delay_between_batches
        self._session = _build_session()

    # ------------------------------------------------------------------
    # API pública
    # ------------------------------------------------------------------

    def extract_ibge(self) -> list[dict]:
        """
        Extrai os dados brutos da API do IBGE para todas as combinações
        UF × variável × sexo configuradas.

        Returns
        -------
        list[dict]
            Lista de documentos brutos prontos para o Transform.
        """
        todos = []
        uf_batches = self._chunk(self._ufs, self._batch_size)

        for idx_var, chave_var in enumerate(self._variaveis):
            id_var, nome_var = VARIAVEIS[chave_var]
            logger.info(
                "Extraindo variável '%s' (%s/%s)...",
                chave_var,
                idx_var + 1,
                len(self._variaveis),
            )

            for idx_batch, batch in enumerate(uf_batches):
                logger.debug(
                    "  Lote %s/%s: UFs %s",
                    idx_batch + 1,
                    len(uf_batches),
                    batch,
                )
                docs = self._fetch_batch(id_var, nome_var, batch)
                todos.extend(docs)

                if idx_batch < len(uf_batches) - 1:
                    time.sleep(self._delay)

        logger.info("Total de documentos brutos extraídos: %d", len(todos))
        return todos

    # Atalho mantido para compatibilidade com main.py antigo
    def extract_ibge_desocupacao(self) -> list[dict]:
        """Compatibilidade retroativa: extrai apenas a taxa de desocupação."""
        original_vars = self._variaveis
        self._variaveis = ["desocupacao"]
        docs = self.extract_ibge()
        self._variaveis = original_vars
        return docs

    # ------------------------------------------------------------------
    # Métodos internos
    # ------------------------------------------------------------------

    def _fetch_batch(
        self, id_variavel: int, nome_variavel: str, uf_siglas: list[str]
    ) -> list[dict]:
        """Faz uma chamada à API para um lote de UFs e retorna documentos brutos."""
        codigos = [str(UFS[s]) for s in uf_siglas]
        localidades_param = f"N3[{','.join(codigos)}]"

        url = f"{BASE_URL}/{id_variavel}"
        params = {
            "localidades": localidades_param,
            "classificacao": CATEGORIAS_SEXO,
        }

        try:
            resp = self._session.get(url, params=params, timeout=30)
            resp.raise_for_status()
        except requests.exceptions.HTTPError as exc:
            logger.error("Erro HTTP %s ao buscar variável %s: %s", exc.response.status_code, id_variavel, exc)
            return []
        except requests.exceptions.RequestException as exc:
            logger.error("Erro de rede ao buscar variável %s: %s", id_variavel, exc)
            return []

        try:
            data = resp.json()
        except ValueError:
            logger.error("Resposta inválida (não é JSON) para variável %s.", id_variavel)
            return []

        if not data or not isinstance(data, list):
            logger.warning("Resposta vazia para variável %s.", id_variavel)
            return []

        return self._parse_response(data, nome_variavel, id_variavel)

    def _parse_response(
        self, data: list, nome_variavel: str, id_variavel: int
    ) -> list[dict]:
        """Transforma a resposta JSON da API em lista de documentos brutos."""
        documentos = []

        for item in data:
            unidade = item.get("unidade", "%")

            for resultado in item.get("resultados", []):
                cats = resultado.get("classificacoes", [{}])[0].get("categoria", {})
                categoria = list(cats.values())[0] if cats else "Desconhecido"

                for serie_info in resultado.get("series", []):
                    loc = serie_info.get("localidade", {})
                    documentos.append({
                        "id_variavel": id_variavel,
                        "variavel": nome_variavel,
                        "unidade": unidade,
                        "localidade": loc.get("nome", ""),
                        "id_localidade": loc.get("id", ""),
                        "nivel_geografico": loc.get("nivel", {}).get("nome", ""),
                        "categoria_sexo": categoria,
                        "serie_temporal": serie_info.get("serie", {}),
                    })

        return documentos

    # ------------------------------------------------------------------
    # Utilidade
    # ------------------------------------------------------------------

    @staticmethod
    def _chunk(lst: list, size: int) -> list[list]:
        return [lst[i : i + size] for i in range(0, len(lst), size)]
