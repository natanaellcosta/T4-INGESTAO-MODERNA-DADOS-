 
# Arquitetura — Ingestão sample_mflix

## 1. Objetivo

Implementar uma pipeline parametrizada de ingestão de dados do MongoDB Atlas para o Databricks, contemplando seis coleções, cargas full e incremental, controle de execução, qualidade, rastreabilidade e idempotência.

## 2. Diagrama da arquitetura

```mermaid
flowchart TD
    M[(MongoDB Atlas - sample_mflix)]
    E[Extracao parametrizada - PyMongo]
    L[Landing - JSON Lines]
    Q[Validacao de qualidade - PySpark]
    B[(Bronze - Delta Lake)]
    R[(Quarentena)]
    C[(control_ingestion_log)]
    N[Notebook Executar_Pipeline]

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

## 3. Camadas da arquitetura

### Origem

MongoDB Atlas, banco sample_mflix, contemplando as coleções movies, comments, users, theaters, sessions e embedded_movies.

### Landing

- Catálogo: meucatalogo.
- Schema: landing.
- Volume: mflix.
- Formato: JSON Lines.
- Organização dos arquivos por coleção e execução.
- Caminho: /Volumes/meucatalogo/landing/mflix/
- Nomenclatura: <collection>_<ingestion_id>.json.

### Bronze

- Catálogo: meucatalogo.
- Schema: bronze.
- Formato de armazenamento: Delta Lake.
- Particionamento pela coluna _ingestion_date.
- Preservação dos dados de origem em payload JSON.
- Inclusão de metadados de rastreabilidade.
- Controle de duplicidade por identificador e hash.

### Controle

Tabela: meucatalogo.bronze.control_ingestion_log.

Responsável pelo registro das execuções, status, contagens, identificadores de ingestão e controle da watermark.

### Quarentena

Tabela: meucatalogo.bronze.quarentena_ingestao.

Responsável pelo armazenamento dos registros que não atendem às regras de qualidade aplicadas pela pipeline.

## 4. Decisões técnicas

### Formato dos arquivos na Landing

Decisão: JSON Lines.

Justificativa: permite preservar documentos semiestruturados provenientes do MongoDB, incluindo estruturas aninhadas e arrays, facilitando a leitura pelo PySpark.

### Acionamento da Bronze

Decisão: processamento batch acionado pelo notebook Executar_Pipeline.

Justificativa: permite executar e controlar as etapas de extração, armazenamento, validação e carregamento de maneira integrada.

A implementação atual utiliza leitura batch com Spark, sem Auto Loader ou trigger file_arrived automatizado.

### Estratégia de idempotência

Decisão: utilização de MERGE com identificador de origem (_source_id) e hash do registro (_record_hash).

Justificativa: evita a duplicação de registros já processados durante novas execuções da pipeline.

### Tratamento de schema drift

Decisão: preservação do documento de origem em uma coluna payload do tipo STRING, contendo JSON.

Justificativa: permite acomodar diferenças estruturais entre documentos do MongoDB sem exigir alterações constantes no schema da tabela Bronze.

### Segurança e projection pushdown

A conexão com o MongoDB utiliza credenciais armazenadas no Databricks Secrets.

A extração utiliza projeções para excluir campos sensíveis ou desnecessários diretamente na origem:

- users: exclusão de password.
- sessions: exclusão de jwt.
- embedded_movies: exclusão de plot_embedding.

Essa abordagem reduz o volume transferido e protege informações sensíveis.

## 5. Modos de carga por coleção

| Coleção | Modo | Watermark | Justificativa |
|---|---|---|---|
| movies | Full | - | Simplificação do tratamento de documentos heterogêneos e datas em formato string. |
| comments | Incremental | date | Campo temporal adequado para identificar novos documentos. |
| users | Full | - | Coleção de baixo volume. |
| theaters | Full | - | Volume reduzido e ausência de watermark adequada. |
| sessions | Full | - | Coleção de baixo volume, podendo estar vazia. |
| embedded_movies | Full | - | Carga simplificada com exclusão dos embeddings. |

## 6. Controle incremental

A coleção comments utiliza o campo date como watermark.

A watermark é recuperada da tabela de controle e utilizada como filtro na origem.

A atualização da watermark ocorre após uma execução bem-sucedida.

Execuções sem novos registros são tratadas como sucesso, sem duplicação dos dados existentes.

## 7. Organização da solução

- config/collections.json: parâmetros das coleções.
- config/pipeline_config.yaml: configurações gerais.
- src/extractor.py: extração dos dados.
- src/loader.py: armazenamento na Landing e Bronze.
- src/control.py: controle das execuções e watermark.
- src/quality.py: validação de qualidade.
- jobs/ingestion_job.py: orquestração da ingestão.
- notebooks/Executar_Pipeline: execução da pipeline.
- docs/evidencias/: evidências de execução e validação.

## 8. Evidências e validações

As evidências armazenadas em docs/evidencias/ contemplam:

- Carga full inicial.
- Carga incremental sem novidades.
- Carga incremental com novos dados.
- Idempotência.
- Persistência da watermark.
- Qualidade das seis coleções.
- Rastreabilidade.
- Particionamento Delta.
- Teste de quarentena.
- Reconciliação entre origem e destino.
- Controle das execuções.

## 9. Conclusão

A solução implementa uma pipeline parametrizada de ingestão moderna de dados, utilizando MongoDB Atlas, PyMongo, PySpark, Unity Catalog e Delta Lake, com mecanismos de segurança, qualidade, rastreabilidade e controle incremental.
