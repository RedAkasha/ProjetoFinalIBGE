import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

# Valores que a API do IBGE usa para "dado indisponível"
_VALORES_NULOS = {"...", "-", "", None}

# Mapeamento de nome completo → sigla da UF
_NOME_PARA_SIGLA: dict[str, str] = {
    "Acre": "AC", "Alagoas": "AL", "Amazonas": "AM", "Amapá": "AP",
    "Bahia": "BA", "Ceará": "CE", "Distrito Federal": "DF",
    "Espírito Santo": "ES", "Goiás": "GO", "Maranhão": "MA",
    "Minas Gerais": "MG", "Mato Grosso do Sul": "MS", "Mato Grosso": "MT",
    "Pará": "PA", "Paraíba": "PB", "Pernambuco": "PE", "Piauí": "PI",
    "Paraná": "PR", "Rio de Janeiro": "RJ", "Rio Grande do Norte": "RN",
    "Rondônia": "RO", "Roraima": "RR", "Rio Grande do Sul": "RS",
    "Santa Catarina": "SC", "Sergipe": "SE", "São Paulo": "SP",
    "Tocantins": "TO",
}


def _periodo_para_label(periodo: str) -> str:
    """
    Converte código de período IBGE (YYYYTT) em label legível.

    Exemplos
    --------
    '202501' → '1º Trim/2025'
    '202304' → '4º Trim/2023'
    """
    ano = periodo[:4]
    trimestre = int(periodo[4:])
    sufixo = ["1º", "2º", "3º", "4º"][trimestre - 1]
    return f"{sufixo} Trim/{ano}"


def _parse_taxa(valor: str | None) -> float | None:
    """
    Converte string da API em float.

    Trata os marcadores de nulo do IBGE ('...', '-', '') como None.
    Substitui vírgula decimal por ponto antes da conversão.
    """
    if valor in _VALORES_NULOS:
        return None
    try:
        return float(str(valor).replace(",", "."))
    except (ValueError, TypeError):
        logger.debug("Valor não convertível para float: %r", valor)
        return None


# ---------------------------------------------------------------------------
# Classe Transform
# ---------------------------------------------------------------------------

class Transform:
    """
    Normaliza os documentos brutos retornados por Extract em registros
    curados prontos para o MongoDB, com um documento por trimestre.

    Modelagem dos documentos
    ------------------------
    Cada documento representa **um único ponto de dados**:
        (variavel, uf, sexo, periodo)

    Chave composta para upsert (evita duplicidade em reexecuções):
        periodo + uf_sigla + id_variavel + categoria_sexo

    Campos do documento
    -------------------
    - id_variavel      : int   — código interno da variável no IBGE
    - variavel         : str   — nome legível (ex: "Taxa de desocupação")
    - unidade          : str   — unidade de medida (ex: "%")
    - uf_sigla         : str   — sigla da UF (ex: "PE")
    - uf_nome          : str   — nome completo da UF
    - nivel_geografico : str   — "Unidade da Federação"
    - categoria_sexo   : str   — "Total" | "Homens" | "Mulheres"
    - periodo          : str   — código IBGE do período (ex: "202501")
    - ano              : int   — ano extraído do período
    - trimestre        : int   — trimestre (1-4) extraído do período
    - label            : str   — "1º Trim/2025"
    - taxa             : float | None — valor em %
    - atualizado_em    : str   — ISO 8601 UTC do momento da transformação
    """

    def transform(self, documentos_brutos: list[dict]) -> list[dict]:
        """
        Transforma uma lista de documentos brutos em registros curados.

        Parameters
        ----------
        documentos_brutos : list[dict]
            Saída de Extract.extract_ibge().

        Returns
        -------
        list[dict]
            Lista de registros normalizados (um por trimestre × combinação).
        """
        registros = []
        agora = datetime.now(timezone.utc).isoformat()
        nulos = 0

        for doc in documentos_brutos:
            uf_sigla = _NOME_PARA_SIGLA.get(doc.get("localidade", ""), "")
            if not uf_sigla:
                logger.debug("UF desconhecida: %r — ignorando.", doc.get("localidade"))
                continue

            for periodo, valor_raw in doc.get("serie_temporal", {}).items():
                # Valida formato do período (deve ser YYYYTT com TT ∈ {01,02,03,04})
                if len(periodo) != 6 or not periodo.isdigit():
                    logger.debug("Período inválido: %r — ignorando.", periodo)
                    continue

                trimestre = int(periodo[4:])
                if trimestre not in (1, 2, 3, 4):
                    continue

                taxa = _parse_taxa(valor_raw)
                if taxa is None:
                    nulos += 1

                registros.append({
                    "id_variavel":      doc["id_variavel"],
                    "variavel":         doc["variavel"],
                    "unidade":          doc.get("unidade", "%"),
                    "uf_sigla":         uf_sigla,
                    "uf_nome":          doc["localidade"],
                    "nivel_geografico": doc.get("nivel_geografico", "Unidade da Federação"),
                    "categoria_sexo":   doc["categoria_sexo"],
                    "periodo":          periodo,
                    "ano":              int(periodo[:4]),
                    "trimestre":        trimestre,
                    "label":            _periodo_para_label(periodo),
                    "taxa":             taxa,
                    "atualizado_em":    agora,
                })

        logger.info(
            "Transform concluído: %d registros gerados, %d valores nulos.",
            len(registros),
            nulos,
        )
        return registros
