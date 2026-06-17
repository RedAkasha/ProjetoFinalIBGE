"""
Pipeline ETL — Taxa de Desocupação, Participação e Informalidade (PNAD Contínua)
Orquestração com Prefect.
"""
import logging
from prefect import flow, task, get_run_logger

from src.extract import Extract
from src.transform import Transform
from src.load import Load

# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------

@task(name="Extrair dados IBGE", retries=2, retry_delay_seconds=30)
def task_extract(ufs: list[str] | None = None, variaveis: list[str] | None = None) -> list[dict]:
    """
    Extrai os dados brutos da API pública do IBGE.

    Parâmetros
    ----------
    ufs : list[str] | None
        Siglas das UFs a consultar. Se None, consulta todas as 27 UFs.
    variaveis : list[str] | None
        Variáveis a consultar: 'desocupacao', 'participacao', 'informalidade'.
        Se None, consulta todas as três.
    """
    logger = get_run_logger()
    logger.info("Iniciando extração via API do IBGE...")

    extractor = Extract(ufs=ufs, variaveis=variaveis)
    docs = extractor.extract_ibge()

    logger.info("Extração concluída: %d documentos brutos.", len(docs))
    return docs


@task(name="Transformar dados")
def task_transform(docs_brutos: list[dict]) -> list[dict]:
    """
    Normaliza, converte tipos e enriquece os documentos brutos.
    Trata valores nulos ('...', '-') e adiciona metadados.
    """
    logger = get_run_logger()
    logger.info("Iniciando transformação de %d documentos...", len(docs_brutos))

    transformer = Transform()
    registros = transformer.transform(docs_brutos)

    logger.info("Transformação concluída: %d registros curados.", len(registros))
    return registros


@task(name="Carregar no MongoDB Atlas")
def task_load(
    registros: list[dict],
    db_name: str = "ibge",
    collection_name: str = "pnad_continua",
) -> None:
    """
    Persiste os registros curados no MongoDB Atlas usando upsert idempotente.
    Garante que reexecuções não criem duplicidades.
    """
    logger = get_run_logger()
    logger.info(
        "Carregando %d registros em '%s.%s'...",
        len(registros),
        db_name,
        collection_name,
    )

    loader = Load()
    loader.upsert_in_mongo(registros, db_name, collection_name)

    logger.info("Carga concluída.")


# ---------------------------------------------------------------------------
# Flow principal
# ---------------------------------------------------------------------------

@flow(
    name="ETL IBGE PNAD Contínua",
    description=(
        "Pipeline completo: extrai Taxa de Desocupação, Participação na Força "
        "de Trabalho e Informalidade da API do IBGE para todas as UFs, "
        "transforma e persiste no MongoDB Atlas."
    ),
)
def etl_ibge(
    ufs: list[str] | None = None,
    variaveis: list[str] | None = None,
    db_name: str = "ibge",
    collection_name: str = "pnad_continua",
) -> None:
    """
    Flow Prefect que orquestra o pipeline ETL completo.

    Parâmetros
    ----------
    ufs : list[str] | None
        Subconjunto de UFs a processar (ex: ["PE", "SP", "RJ"]).
        Se None, processa todas as 27 UFs.
    variaveis : list[str] | None
        Subconjunto de variáveis (ex: ["desocupacao"]).
        Se None, processa as 3 variáveis.
    db_name : str
        Nome do banco no MongoDB Atlas.
    collection_name : str
        Nome da coleção no MongoDB Atlas.
    """
    docs_brutos = task_extract(ufs=ufs, variaveis=variaveis)
    registros   = task_transform(docs_brutos)
    task_load(registros, db_name=db_name, collection_name=collection_name)


# ---------------------------------------------------------------------------
# Execução direta (sem servidor Prefect)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )
    etl_ibge()
