# Orquestracao da pipeline de ingestao MongoDB

import sys
import json
import yaml

from pathlib import Path
from datetime import timezone
from pyspark.sql import SparkSession
from databricks.sdk.runtime import dbutils


# Localizar a raiz do projeto
ROOT = Path(__file__).resolve().parent.parent

sys.path.insert(0, str(ROOT))
from jobs.bronze_job import processar_bronze

# Importar os modulos de extracao
from src.extractor import (
    conectar_mongodb,
    extrair_lotes
)


# Importar os modulos de carregamento
from src.loader import (
    preparar_ambiente,
    gravar_landing
)


# Importar os modulos de controle
from src.control import (
    criar_tabela_controle,
    gerar_ingestion_id,
    horario_utc,
    obter_watermark,
    registrar_execucao
)


# Importar os modulos de qualidade
from src.quality import reconciliar_acumulado


def carregar_configuracoes():

    with open(
        ROOT / "config" / "pipeline_config.yaml",
        encoding="utf-8"
    ) as arquivo:
        config = yaml.safe_load(arquivo)

    with open(
        ROOT / "config" / "collections.json",
        encoding="utf-8"
    ) as arquivo:
        colecoes = json.load(arquivo)["collections"]

    return config, colecoes


def processar_colecao(
    spark,
    client,
    config,
    config_colecao
):

    colecao = config_colecao["collection"]
    modo = config_colecao["modo_carga"]
    campo_watermark = config_colecao["campo_watermark"]

    ingestion_id = gerar_ingestion_id()
    inicio = horario_utc()

    watermark_inicial = None
    watermark_final = None

    qtd_lida = 0
    qtd_gravada = 0

    status = "FAILED"
    mensagem_erro = None

    destino = config["destination"]

    tabela = (
        f"{destino['catalog']}."
        f"{destino['bronze_schema']}."
        f"{config_colecao['destino']}"
    )

    print("\n" + "=" * 60)
    print(f"Colecao: {colecao}")
    print(f"Modo de carga: {modo}")
    print(f"Ingestion ID: {ingestion_id}")

    try:

        # Recuperar a ultima watermark
        if modo == "incremental":

            watermark_inicial = obter_watermark(
                spark,
                config,
                colecao
            )

            if (
                watermark_inicial is not None
                and watermark_inicial.tzinfo is None
            ):
                watermark_inicial = (
                    watermark_inicial.replace(
                        tzinfo=timezone.utc
                    )
                )

        watermark_final = watermark_inicial

        print(
            f"Watermark inicial: {watermark_inicial}"
        )

        # Extrair documentos em lotes
        lotes = extrair_lotes(
            client,
            config,
            config_colecao,
            watermark_inicial
        )

        # Identificar a maior watermark extraida
        def acompanhar_lotes():

            nonlocal watermark_final

            for lote in lotes:

                if modo == "incremental":

                    for documento in lote:

                        valor = documento.get(
                            campo_watermark
                        )

                        if valor is not None:

                            if (
                                watermark_final is None
                                or valor > watermark_final
                            ):
                                watermark_final = valor

                yield lote

        # Gravar dados na Landing
        caminho, qtd_lida = gravar_landing(
            acompanhar_lotes(),
            config,
            config_colecao,
            ingestion_id
        )

        print(f"Documentos extraidos: {qtd_lida}")
        print(f"Arquivo Landing: {caminho}")

        # Verificar se existem documentos
        if qtd_lida == 0:

            print("Nenhum documento para processar.")

            status = "SUCCESS"

        else:

            # Processar camada Bronze
            resultado_bronze = processar_bronze(
                spark,
                caminho,
                config,
                config_colecao,
                ingestion_id,
                qtd_lida
            )

            tabela = resultado_bronze["tabela"]
            qtd_gravada = resultado_bronze["qtd_gravada"]
            qtd_reconciliada = resultado_bronze["qtd_reconciliada"]
            qtd_invalidos = resultado_bronze["qtd_invalidos"]
            qualidade = resultado_bronze["qualidade"]

            status = qualidade["status"]
            mensagem_erro = qualidade["mensagem_erro"] or None

            print(f"Registros em quarentena: {qtd_invalidos}")
            print(f"Registros novos gravados: {qtd_gravada}")
            print(f"Registros reconciliados: {qtd_reconciliada}")

            print("Indicadores de qualidade:")

            print(
                json.dumps(
                    qualidade,
                    indent=4,
                    ensure_ascii=False
                )
            )

        # Reconciliacao acumulada
        if spark.catalog.tableExists(tabela):

            database = config["source"]["database"]

            qtd_origem = (
                client[database][colecao]
                .count_documents({})
            )

            acumulado = reconciliar_acumulado(
                spark,
                tabela,
                qtd_origem
            )

            print("Reconciliacao acumulada:")

            print(
                json.dumps(
                    acumulado,
                    indent=4,
                    ensure_ascii=False
                )
            )

            if (
                acumulado["pct_divergencia_acumulada"]
                > config["quality"]["max_divergence_pct"]
            ):

                status = "PARTIAL"

                mensagem_erro = (
                    (mensagem_erro + "; ")
                    if mensagem_erro else ""
                ) + "Divergencia acumulada acima do limite"

    except Exception as erro:

        status = "FAILED"

        mensagem_erro = (
            f"Erro durante o processamento: "
            f"{type(erro).__name__}"
        )

        print(mensagem_erro)

    finally:

        # Nao avancar a watermark em caso de falha
        if status != "SUCCESS":

            watermark_final = watermark_inicial

        fim = horario_utc()

        # Registrar a execucao na tabela de controle
        registrar_execucao(
            spark,
            config,
            ingestion_id,
            colecao,
            modo,
            watermark_inicial,
            watermark_final,
            qtd_lida,
            qtd_gravada,
            inicio,
            fim,
            status,
            mensagem_erro
        )

        print(f"Watermark final: {watermark_final}")
        print(f"Status final: {status}")

        print(
            f"Duracao: "
            f"{(fim - inicio).total_seconds():.2f}s"
        )

    return {
        "collection": colecao,
        "ingestion_id": ingestion_id,
        "load_type": modo,
        "qtd_lida": qtd_lida,
        "qtd_gravada": qtd_gravada,
        "status": status
    }


def main():

    print("Iniciando pipeline de ingestao MongoDB")

    spark = (
        SparkSession.builder
        .appName("sample_mflix_ingestion")
        .getOrCreate()
    )

    config, colecoes = carregar_configuracoes()

    # Preparar schemas e volume
    preparar_ambiente(
        spark,
        config
    )

    # Criar tabela de controle
    criar_tabela_controle(
        spark,
        config
    )

    # Conectar ao MongoDB
    client = conectar_mongodb(
        config,
        dbutils
    )

    resultados = []

    try:

        # Processar todas as colecoes configuradas
        for config_colecao in colecoes:

            resultado = processar_colecao(
                spark,
                client,
                config,
                config_colecao
            )

            resultados.append(resultado)

    finally:

        client.close()

    print("\n" + "=" * 60)
    print("RESUMO FINAL DA PIPELINE")
    print("=" * 60)

    for resultado in resultados:

        print(
            json.dumps(
                resultado,
                ensure_ascii=False
            )
        )

    if any(
        resultado["status"] != "SUCCESS"
        for resultado in resultados
    ):

        raise RuntimeError(
            "Pipeline finalizada com pendencias."
        )

    print("Pipeline finalizada com sucesso!")


if __name__ == "__main__":
    main()