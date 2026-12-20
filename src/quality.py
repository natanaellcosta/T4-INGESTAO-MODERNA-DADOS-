# Modulo de reconciliacao e qualidade dos dados

from pyspark.sql import functions as F


def calcular_percentual(quantidade, total):
    if total == 0:
        return 0.0

    return (quantidade / total) * 100


def calcular_divergencia(origem, destino):
    if origem == 0:
        return 0.0 if destino == 0 else 100.0

    return abs(origem - destino) / origem * 100


def validar_qualidade(
    df,
    qtd_origem,
    qtd_destino,
    config
):
    limites = config["quality"]

    total = df.count()

    # Verificar identificadores nulos
    qtd_nulos = df.filter(
        F.col("_source_id").isNull()
    ).count()

    # Verificar identificadores duplicados
    duplicados = (
        df.filter(F.col("_source_id").isNotNull())
        .groupBy("_source_id")
        .count()
        .filter(F.col("count") > 1)
    )

    qtd_duplicados = (
        duplicados
        .agg(F.sum(F.col("count") - 1))
        .first()[0] or 0
    )

    # Calcular indicadores de qualidade
    pct_nulos = calcular_percentual(
        qtd_nulos, total
    )

    pct_duplicados = calcular_percentual(
        qtd_duplicados, total
    )

    pct_divergencia = calcular_divergencia(
        qtd_origem, qtd_destino
    )

    problemas = []

    if pct_divergencia > limites["max_divergence_pct"]:
        problemas.append("Divergencia acima do limite")

    if pct_nulos > limites["max_null_source_id_pct"]:
        problemas.append("Identificadores nulos")

    if pct_duplicados > limites["max_duplicate_pct"]:
        problemas.append("Identificadores duplicados")

    status = "PARTIAL" if problemas else "SUCCESS"

    return {
        "qtd_origem": qtd_origem,
        "qtd_destino": qtd_destino,
        "qtd_validada": total,
        "qtd_nulos": qtd_nulos,
        "qtd_duplicados": qtd_duplicados,
        "pct_nulos": pct_nulos,
        "pct_duplicados": pct_duplicados,
        "pct_divergencia": pct_divergencia,
        "status": status,
        "mensagem_erro": "; ".join(problemas)
    }


def reconciliar_acumulado(
    spark,
    tabela,
    qtd_origem
):
    df = spark.table(tabela)

    qtd_destino = df.count()

    qtd_ids_distintos = (
        df.select("_source_id")
        .filter(F.col("_source_id").isNotNull())
        .distinct()
        .count()
    )

    return {
        "tabela": tabela,
        "qtd_origem": qtd_origem,
        "qtd_destino_acumulada": qtd_destino,
        "qtd_ids_distintos": qtd_ids_distintos,
        "pct_divergencia_acumulada": calcular_divergencia(
            qtd_origem,
            qtd_ids_distintos
        )
    }