# Trabalho Final — Ingestão Moderna de Dados

## 1. Objetivo

Desenvolver uma pipeline parametrizada de ingestão de dados do MongoDB Atlas para o Databricks, utilizando o banco sample_mflix.

A solução contempla cargas full e incremental, persistência de watermark, controle de execução, qualidade de dados, rastreabilidade, segurança e idempotência.

## 2. Tecnologias utilizadas

- Python
- PyMongo
- PySpark
- MongoDB Atlas
- Databricks
- Unity Catalog
- Delta Lake
- JSON Lines
- Git e GitHub
- Databricks Secrets

## 3. Arquitetura da solução

```mermaid
flowchart TD
    M[(MongoDB Atlas - sample_mflix)]
    N[Notebook Executar_Pipeline]
    E[Extracao parametrizada - PyMongo]
    L[Landing - JSON Lines]
    Q[Validacao de qualidade - PySpark]
    B[(Bronze - Delta Lake)]
    R[(Quarentena)]
    C[(control_ingestion_log)]

    N --> E
    M --> E
    E --> L
    L --> Q
    Q -->|Registros validos| B
    Q -->|Registros invalidos| R
    E --> C
    B --> C
    R --> C
    C -->|Watermark persistida| E
```

A documentação detalhada da arquitetura está disponível em [docs/ARQUITETURA.md](docs/ARQUITETURA.md).

## 4. Coleções processadas

| Coleção | Modo de carga | Watermark |
|---|---|---|
| movies | Full | Não se aplica |
| comments | Incremental | date |
| users | Full | Não se aplica |
| theaters | Full | Não se aplica |
| sessions | Full | Não se aplica |
| embedded_movies | Full | Não se aplica |

## 5. Estrutura do projeto

```text

.
├── README.md
├── CONTRIBUICOES.md
├── config/
│   ├── collections.json
│   └── pipeline_config.yaml
├── src/
│   ├── extractor.py
│   ├── loader.py
│   ├── control.py
│   └── quality.py
├── jobs/
│   ├── ingestion_job.py
│   └── bronze_job.py
├── notebooks/
│   └── Executar_Pipeline
└── docs/
    ├── ARQUITETURA.md
    └── evidencias/

```

## 6. Decisões técnicas

- Pipeline parametrizada para processamento das seis coleções.
- Extração de dados utilizando PyMongo.
- Projection pushdown para exclusão de campos sensíveis ou desnecessários.
- Armazenamento de arquivos brutos em JSON Lines na Landing.
- Armazenamento na Bronze utilizando Delta Lake.
- Particionamento pela coluna _ingestion_date.
- Preservação dos documentos de origem em payload JSON.
- Controle de duplicidade utilizando identificador de origem e hash.
- Persistência da watermark na tabela de controle.
- Validação de qualidade e direcionamento de registros inválidos para quarentena.
- Utilização de Databricks Secrets para gerenciamento de credenciais.

O processamento da Bronze ocorre em batch, acionado pelo notebook Executar_Pipeline, sem utilização de Auto Loader ou trigger file_arrived automatizado.

## 7. Como executar

### Pré-requisitos

- Ambiente Databricks com Unity Catalog.
- Acesso ao MongoDB Atlas e ao banco sample_mflix.
- Biblioteca pymongo instalada.
- Credencial do MongoDB configurada no Databricks Secrets.
- Permissões para criação e utilização de volumes e tabelas.

### Procedimento

1. Clonar o repositório no Databricks.
2. Configurar a credencial de acesso ao MongoDB Atlas no Databricks Secrets, utilizando o escopo mongodb e a chave uri.
3. Configurar os parâmetros em config/pipeline_config.yaml.
4. Verificar as configurações das coleções em config/collections.json.
5. Abrir o notebook notebooks/Executar_Pipeline.
6. Conectar o ambiente de processamento.
7. Executar as células de configuração e execução da pipeline.
8. Consultar as tabelas Bronze e a tabela de controle das execuções.
9. Executar separadamente as células de validação, conforme necessário.

As células de inserção de documentos fictícios e testes de quarentena devem ser executadas somente em cenários controlados de validação.

## 8. Controle e monitoramento

A tabela de controle utilizada pela solução é:

meucatalogo.bronze.control_ingestion_log

Essa tabela permite acompanhar as execuções, os status, as contagens de registros e a persistência da watermark.

Consulta para acompanhamento:

```sql
SELECT *
FROM meucatalogo.bronze.control_ingestion_log;
```

## 9. Evidências de execução

As evidências estão disponíveis na pasta [docs/evidencias/](docs/evidencias/).

Foram documentados os seguintes cenários:

- Carga full inicial.
- Carga incremental sem novos registros.
- Carga incremental com novos registros.
- Validação de idempotência.
- Persistência da watermark.
- Projection pushdown.
- Qualidade das seis coleções.
- Rastreabilidade dos registros.
- Particionamento Delta.
- Teste de quarentena.
- Reconciliação entre origem e destino.
- Controle das execuções.

## 10. Segurança

As credenciais de conexão com o MongoDB são gerenciadas pelo Databricks Secrets.

Os campos password da coleção users e jwt da coleção sessions são excluídos durante a extração.

O campo plot_embedding da coleção embedded_movies também é excluído para reduzir o volume de dados transferidos.

## Limitações conhecidas

- A pipeline utiliza processamento em batch, sem ingestão contínua em tempo real.
- A carga incremental depende do campo date da coleção comments e da persistência da watermark.
- Alterações em documentos anteriores à watermark podem não ser capturadas.
- A camada Bronze utiliza documentos em formato JSON bruto, exigindo tratamento e normalização em uma futura camada Silver.
- Os campos password, jwt e plot_embedding são excluídos na extração por decisões de segurança e desempenho. Portanto, a fidelidade à origem é parcial para esses campos.
- A execução está sujeita aos limites computacionais do Databricks Free Edition.
- A execução é acionada manualmente pelo notebook, sem agendamento automatizado.

## 11. Conclusão

O projeto demonstra a aplicação de conceitos de engenharia de dados na construção de uma pipeline parametrizada de ingestão, contemplando processamento full e incremental, qualidade, segurança, rastreabilidade, idempotência e monitoramento das execuções.

## 12. Autor

Natanael Costa

Trabalho individual — Ingestão Moderna de Dados.