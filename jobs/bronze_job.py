# Processamento da camada Bronze

from pyspark.sql import functions as F

from src.loader import (
    preparar_bronze,
    gravar_bronze,
    gravar_quarentena
)

from src.quality import validar_qualidade


def processar_bronze(
    spark,
    caminho,
    config,
    config_colecao,
    ingestion_id,
    qtd_lida
):

    # Preparar DataFrame Bronze
    df = preparar_bronze(
        spark,
        caminho,
        config,
        config_colecao,
        ingestion_id
    )

    # Identificar registros invalidos
    condicao_invalida = (
        F.col("_source_id").isNull()
        | F.col("payload").isNull()
        | (F.trim(F.col("_source_id")) == "")
        | (F.trim(F.col("payload")) == "")
    )

    df_invalidos = df.filter(condicao_invalida)
    qtd_invalidos = df_invalidos.count()

    # Enviar registros invalidos para quarentena
    if qtd_invalidos > 0:
        gravar_quarentena(
            spark,
            df_invalidos,
            config,
            config_colecao,
            "Source ID ou payload invalido"
        )

    # Separar registros validos
    df_validos = df.filter(~condicao_invalida)

    if df_validos.isEmpty():
        raise ValueError(
            "Todos os registros foram enviados para quarentena."
        )

    # Gravar na Bronze
    tabela = gravar_bronze(
        spark,
        df_validos,
        config,
        config_colecao
    )

    df_destino = spark.table(tabela)

    # Contar registros gravados
    qtd_gravada = (
        df_destino
        .filter(F.col("_ingestion_id") == ingestion_id)
        .count()
    )

    # Reconciliar registros
    chaves = ["_source_id", "_record_hash"]

    qtd_reconciliada = (
        df_validos.select(*chaves)
        .join(
            df_destino.select(*chaves).distinct(),
            on=chaves,
            how="left_semi"
        )
        .count()
    )

    # Validar qualidade
    qualidade = validar_qualidade(
        df,
        qtd_lida,
        qtd_reconciliada,
        config
    )

    if qtd_invalidos > 0:
        qualidade["status"] = "PARTIAL"

        mensagem = qualidade["mensagem_erro"]

        qualidade["mensagem_erro"] = (
            (mensagem + "; " if mensagem else "")
            + f"{qtd_invalidos} registros em quarentena"
        )

    return {
        "tabela": tabela,
        "qtd_gravada": qtd_gravada,
        "qtd_reconciliada": qtd_reconciliada,
        "qtd_invalidos": qtd_invalidos,
        "qualidade": qualidade
    }