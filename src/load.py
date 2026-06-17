import logging
import os
from dotenv import load_dotenv
from pymongo import MongoClient, UpdateOne
from pymongo.server_api import ServerApi

load_dotenv()

logger = logging.getLogger(__name__)


def _build_uri() -> str:
    """
    Constrói a URI do MongoDB a partir de variáveis de ambiente.

    Variáveis esperadas no .env
    ---------------------------
    DB_USER     : usuário do cluster MongoDB Atlas
    DB_PASSWORD : senha do cluster MongoDB Atlas
    DB_HOST     : host do cluster (ex: cluster0.poqzkmx.mongodb.net)

    Raises
    ------
    EnvironmentError
        Se DB_USER, DB_PASSWORD ou DB_HOST não estiverem definidos.
    """
    user = os.getenv("DB_USER")
    password = os.getenv("DB_PASSWORD")
    host = os.getenv("DB_HOST")

    missing = [k for k, v in {"DB_USER": user, "DB_PASSWORD": password, "DB_HOST": host}.items() if not v]
    if missing:
        raise EnvironmentError(
            f"Variáveis de ambiente obrigatórias ausentes: {', '.join(missing)}. "
            "Defina-as no arquivo .env na raiz do projeto."
        )

    return f"mongodb+srv://{user}:{password}@{host}/"


# ---------------------------------------------------------------------------
# Classe Load
# ---------------------------------------------------------------------------

class Load:
    """
    Carrega os registros curados no MongoDB Atlas usando upsert para evitar
    duplicidades em reexecuções do pipeline.

    A chave composta de upsert é:
        periodo + uf_sigla + id_variavel + categoria_sexo

    Essa combinação identifica de forma única cada ponto de dado, garantindo
    idempotência: executar o pipeline múltiplas vezes atualiza os documentos
    existentes em vez de criar duplicatas.
    """

    def __init__(self):
        self._uri = _build_uri()

    def _get_collection(self, db_name: str, collection_name: str):
        """Retorna (MongoClient, Collection) prontos para uso."""
        client = MongoClient(
            self._uri,
            server_api=ServerApi("1"),
            serverSelectionTimeoutMS=10_000,
        )
        collection = client[db_name][collection_name]
        return client, collection

    # ------------------------------------------------------------------
    # API pública
    # ------------------------------------------------------------------

    def upsert_in_mongo(
        self,
        records: list[dict],
        db_name: str,
        collection_name: str,
        batch_size: int = 500,
    ) -> None:
        """
        Insere ou atualiza registros no MongoDB Atlas usando operações bulk
        de upsert.

        Parameters
        ----------
        records : list[dict]
            Registros curados gerados por Transform.transform().
        db_name : str
            Nome do banco de dados.
        collection_name : str
            Nome da coleção.
        batch_size : int
            Tamanho dos lotes para o bulk_write (padrão: 500).
        """
        if not records:
            logger.warning("Nenhum registro para persistir em '%s.%s'.", db_name, collection_name)
            return

        client, collection = self._get_collection(db_name, collection_name)

        try:
            self._ensure_indexes(collection)
            total_upserted = 0
            total_modified = 0

            for i in range(0, len(records), batch_size):
                batch = records[i : i + batch_size]
                ops = [
                    UpdateOne(
                        filter={
                            "periodo":        r["periodo"],
                            "uf_sigla":       r["uf_sigla"],
                            "id_variavel":    r["id_variavel"],
                            "categoria_sexo": r["categoria_sexo"],
                        },
                        update={"$set": r},
                        upsert=True,
                    )
                    for r in batch
                ]

                result = collection.bulk_write(ops, ordered=False)
                total_upserted += result.upserted_count
                total_modified += result.modified_count

                logger.debug(
                    "Lote %d/%d: %d inseridos, %d atualizados.",
                    i // batch_size + 1,
                    -(-len(records) // batch_size),
                    result.upserted_count,
                    result.modified_count,
                )

            logger.info(
                "Coleção '%s.%s': %d inseridos, %d atualizados.",
                db_name,
                collection_name,
                total_upserted,
                total_modified,
            )

        except Exception as exc:
            logger.error("Erro ao persistir dados: %s", exc, exc_info=True)
            raise
        finally:
            client.close()

    # Compatibilidade retroativa
    def insert_in_mongo(
        self,
        documents: list[dict],
        db_name: str,
        collection_name: str,
    ) -> None:
        """Atalho retrocompatível que delega para upsert_in_mongo."""
        self.upsert_in_mongo(documents, db_name, collection_name)

    # ------------------------------------------------------------------
    # Índices
    # ------------------------------------------------------------------

    def _ensure_indexes(self, collection) -> None:
        """
        Garante que a coleção possui os índices necessários para:
        - upsert eficiente (chave composta única);
        - consultas por uf_sigla, variavel, categoria_sexo, periodo.
        """
        collection.create_index(
            [
                ("periodo",        1),
                ("uf_sigla",       1),
                ("id_variavel",    1),
                ("categoria_sexo", 1),
            ],
            unique=True,
            name="idx_upsert_key",
            background=True,
        )
        collection.create_index([("uf_sigla", 1)], name="idx_uf", background=True)
        collection.create_index([("variavel", 1)], name="idx_variavel", background=True)
        collection.create_index([("categoria_sexo", 1)], name="idx_sexo", background=True)
        collection.create_index([("periodo", 1)], name="idx_periodo", background=True)
        collection.create_index([("ano", 1), ("trimestre", 1)], name="idx_ano_trim", background=True)
