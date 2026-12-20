# Modulo de controle das execucoes da pipeline

from datetime import datetime, timezone
from uuid import uuid4
from pyspark.sql import functions as F


def nome_tabela_controle(config):
    destino = config["destination"]

    return (
        f"{destino['catalog']}."
        f"{destino['bronze_schema']}."
        f"{config['control']['log_table']}"
    )


def criar_tabela_controle(spark, config):
    tabela = nome_tabela_controle(config)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {tabela} (
            _ingestion_id STRING,
            collection STRING,
            load_type STRING,
            watermark_inicial TIMESTAMP,
            watermark_final TIMESTAMP,
            qtd_lida_origem BIGINT,
            qtd_gravada_destino BIGINT,
            start_time TIMESTAMP,
            end_time TIMESTAMP,
            duracao_seg DOUBLE,
            status STRING,
            mensagem_erro STRING
        )
        USING DELTA
    """)

    return tabela


def gerar_ingestion_id():
    return str(uuid4())


def horario_utc():
    return datetime.now(timezone.utc)


def obter_watermark(spark, config, colecao):
    tabela = nome_tabela_controle(config)

    resultado = (
        spark.table(tabela)
        .filter(
            (F.col("collection") == colecao)
            & (F.col("status") == "SUCCESS")
            & (F.col("load_type") == "incremental")
        )
        .agg(
            F.max("watermark_final").alias("watermark")
        )
        .first()
    )

    return resultado["watermark"]


def registrar_execucao(
    spark,
    config,
    ingestion_id,
    colecao,
    load_type,
    watermark_inicial,
    watermark_final,
    qtd_lida,
    qtd_gravada,
    start_time,
    end_time,
    status,
    mensagem_erro=None
):
    tabela = nome_tabela_controle(config)

    duracao = (
        end_time - start_time
    ).total_seconds()

    schema = """
        _ingestion_id STRING,
        collection STRING,
        load_type STRING,
        watermark_inicial TIMESTAMP,
        watermark_final TIMESTAMP,
        qtd_lida_origem BIGINT,
        qtd_gravada_destino BIGINT,
        start_time TIMESTAMP,
        end_time TIMESTAMP,
        duracao_seg DOUBLE,
        status STRING,
        mensagem_erro STRING
    """

    dados = [(
        ingestion_id,
        colecao,
        load_type,
        watermark_inicial,
        watermark_final,
        qtd_lida,
        qtd_gravada,
        start_time,
        end_time,
        duracao,
        status,
        mensagem_erro
    )]

    df = spark.createDataFrame(
        dados,
        schema=schema
    )

    (
        df.write
        .format("delta")
        .mode("append")
        .saveAsTable(tabela)
    )