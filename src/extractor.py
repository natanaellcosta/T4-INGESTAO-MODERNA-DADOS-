# Modulo de extracao de dados do MongoDB

from pymongo import MongoClient
from pymongo.errors import ConnectionFailure
from time import sleep


def conectar_mongodb(config, dbutils):
    origem = config["source"]
    processamento = config["processing"]

    uri = dbutils.secrets.get(
        scope=origem["secret_scope"],
        key=origem["secret_key"]
    )

    tentativas = processamento["max_retries"]
    espera = processamento["retry_delay_seconds"]

    for tentativa in range(tentativas):
        client = MongoClient(
            uri,
            serverSelectionTimeoutMS=origem["timeout_ms"],
            tz_aware=True
        )

        try:
            client.admin.command("ping")
            return client

        except ConnectionFailure:
            client.close()

            if tentativa == tentativas - 1:
                raise RuntimeError(
                    "Falha na conexao com o MongoDB."
                ) from None

            sleep(espera * (2 ** tentativa))


def construir_filtro(config_colecao, watermark=None):
    modo = config_colecao["modo_carga"]
    campo = config_colecao["campo_watermark"]

    if modo == "full":
        return {}

    if modo == "incremental":
        if not campo:
            raise ValueError("Campo watermark obrigatorio.")

        if watermark is None:
            return {}

        return {campo: {"$gt": watermark}}

    raise ValueError("Modo de carga invalido.")


def extrair_lotes(
    client,
    config,
    config_colecao,
    watermark=None
):
    origem = config["source"]

    database = origem["database"]
    collection = config_colecao["collection"]
    batch_size = origem["batch_size"]

    colecao = client[database][collection]

    filtro = construir_filtro(
        config_colecao,
        watermark
    )

    projection = config_colecao.get("projection") or None

    cursor = colecao.find(
        filtro,
        projection
    ).batch_size(batch_size)

    lote = []

    try:
        for documento in cursor:
            lote.append(documento)

            if len(lote) >= batch_size:
                yield lote
                lote = []

        if lote:
            yield lote

    finally:
        cursor.close()