# Modulo de carregamento de dados

import os
from datetime import datetime, timezone
from bson import json_util
from pyspark.sql import functions as F
from delta.tables import DeltaTable

def preparar_ambiente(spark, config):
    destino = config["destination"]

    catalogo = destino["catalog"]
    landing = destino["landing_schema"]
    bronze = destino["bronze_schema"]
    volume = destino["landing_volume"]

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{landing}"
    )

    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{bronze}"
    )

    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS "
        f"{catalogo}.{landing}.{volume}"
    )

def gravar_landing(
    lotes,
    config,
    config_colecao,
    ingestion_id
):
    destino = config["destination"]
    colecao = config_colecao["collection"]

    pasta = (
        f"/Volumes/{destino['catalog']}/"
        f"{destino['landing_schema']}/"
        f"{destino['landing_volume']}/"
        f"{colecao}"
    )

    os.makedirs(pasta, exist_ok=True)

    caminho = f"{pasta}/{colecao}_{ingestion_id}.json"

    quantidade = 0

    with open(caminho, "w", encoding="utf-8") as arquivo:
        for lote in lotes:
            for documento in lote:
                registro = {
                    "_source_id": (
                        str(documento["_id"])
                        if documento.get("_id") is not None
                        else None
                    ),
                    "payload": json_util.dumps(documento)
                }

                arquivo.write(
                    json_util.dumps(registro) + "\n"
                )

                quantidade += 1

    return caminho, quantidade

def preparar_bronze(
    spark,
    caminho,
    config,
    config_colecao,
    ingestion_id
):
    schema = "_source_id STRING, payload STRING"

    df = spark.read.schema(schema).json(caminho)

    df = (
        df
        .withColumn(
            "_ingestion_id",
            F.lit(ingestion_id)
        )
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_source_path",
            F.lit(config["source"]["source_path"])
        )
        .withColumn(
            "_load_type",
            F.lit(config_colecao["modo_carga"])
        )
        .withColumn(
            "_ingestion_date",
            F.to_date("_ingestion_timestamp")
        )
        .withColumn(
            "_record_hash",
            F.sha2("payload", 256)
        )
    )

    return df

def gravar_bronze(
    spark,
    df,
    config,
    config_colecao
):
    destino = config["destination"]

    tabela = (
        f"{destino['catalog']}."
        f"{destino['bronze_schema']}."
        f"{config_colecao['destino']}"
    )

    if df.filter(
        F.col("_source_id").isNull()
    ).count() > 0:
        raise ValueError("Existem registros sem source_id")

    if df.isEmpty():
        return tabela

    df = df.dropDuplicates(
        ["_source_id", "_record_hash"]
    )

    particoes = config["processing"]["output_partitions"]

    df = df.coalesce(particoes)

    if not spark.catalog.tableExists(tabela):
        (
            df.write
            .format(destino["format"])
            .mode("append")
            .partitionBy(destino["partition_column"])
            .saveAsTable(tabela)
        )

    else:
        delta = DeltaTable.forName(spark, tabela)

        (
            delta.alias("destino")
            .merge(
                df.alias("origem"),
                """
                destino._source_id = origem._source_id
                AND destino._record_hash = origem._record_hash
                """
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    return tabela


def gravar_quarentena(
    spark,
    df,
    config,
    config_colecao,
    motivo
):
    destino = config["destination"]

    tabela = (
        f"{destino['catalog']}."
        f"{destino['bronze_schema']}."
        "quarentena_ingestao"
    )

    df_quarentena = (
        df
        .withColumn(
            "_collection",
            F.lit(config_colecao["collection"])
        )
        .withColumn(
            "_motivo_erro",
            F.lit(motivo)
        )
        .withColumn(
            "_quarantine_timestamp",
            F.current_timestamp()
        )
    )

    (
        df_quarentena.write
        .format("delta")
        .mode("append")
        .saveAsTable(tabela)
    )

    return tabela