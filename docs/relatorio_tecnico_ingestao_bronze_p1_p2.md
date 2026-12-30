# Relatório Técnico — Notebooks de Ingestão e Bronze (Correções P1/P2) | Open Water Analytics

**Data original:** 2026-12-24 · **Atualização:** 2026-12-30 · **Status:** P1/P2 implementados e testados (T1–T7); refinamento de ingestão validado com T-PARCIAL; T8/T9 do processamento Bronze/Silver permanecem não executados.

**Objeto:** Este relatório documenta os notebooks `01_api_ingestion` e `02_bronze_processing` (workspace: `Open-Water-Analytics/Open-Water-Analytics-Workspace-Import/`), que juntos formam a unidade de correção dos problemas **P1** (falta de idempotência da Bronze) e **P2** (sobrescrita de arquivos na Landing) identificados na auditoria técnica (`docs/relatorio_auditoria_tecnica.md`). A análise foi feita sobre o código efetivamente presente nos notebooks após a implementação, e as evidências citadas provêm de execuções reais registradas em 2026-12-24.

---

## 1. Identificação

| Atributo | `01_api_ingestion` | `02_bronze_processing` |
|---|---|---|
| Papel no projeto | Ingestão de dados externos (APIs públicas) | Processamento da camada Landing → Bronze |
| Camada Medalhão | Pré-Bronze (produz a Landing/Volume) | Bronze |
| Entradas | USGS OGC API, Open-Meteo Forecast API | Envelopes JSON da Landing (Volume UC) |
| Saídas | 2 arquivos JSON por execução no Volume `/Volumes/open_water_analytics/bronze/landing/` | Tabelas Delta `open_water_analytics.bronze.usgs_monitoring_locations` e `open_water_analytics.bronze.open_meteo_forecasts` |
| Tecnologias | Python (`requests`, `json`, `time`, `random`, `datetime`), `dbutils.fs`, widgets Databricks | PySpark, Delta Lake (`DeltaTable` API), Spark SQL, widgets Databricks |
| Execução | Tarefa `ingestion` do job 533699613715352 (ou interativa) | Tarefa `bronze` do mesmo job |

Ambientes: Databricks Free Edition, compute **serverless** (Spark Connect), Unity Catalog, Delta Lake. Orquestração: Lakeflow Job `[dev may_nasc37] Open Water Analytics - End-to-End Pipeline` (5 tarefas lineares: `ingestion` → `bronze` → `silver` → `gold` → `delta_governance`; `max_concurrent_runs=1`; sem schedule), implantado via Declarative Automation Bundle (DAB).

---

## 2. Visão geral

O pipeline Open Water Analytics segue a arquitetura Medalhão:

1. **`01_api_ingestion`** — extrai localidades de monitoramento da USGS (OGC API) e previsões meteorológicas horárias da Open-Meteo, ambas de caráter **cadastral/previsão** (não são medições de qualidade da água), e persiste os envelopes brutos no Volume de Landing, organizados por fonte e data (`ingestion_date=YYYY-MM-DD`).
2. **`02_bronze_processing`** — lê **todos** os envelopes do diretório da data de execução, desaninha os registros e grava nas tabelas Bronze com metadados de auditoria, de forma **idempotente**.
3. `03_silver_transformation`, `04_gold_analytics` e `05_delta_governance` completam o pipeline (fora do escopo deste relatório).

A correção implementada nestes dois notebooks ataca dois problemas correlacionados detectados na auditoria:

* **P2 — Sobrescrita da Landing:** o notebook 01 gravava arquivos com **nome fixo** (`monitoring_locations.json`, `weather_forecasts.json`) e `dbutils.fs.put(..., True)`. Duas execuções no mesmo dia resolviam para o mesmo caminho e a segunda **destruía** o envelope da primeira (evidência: envelope das 19:11 UTC destruído pela execução do job às 20:54 UTC em 2026-12-24).
* **P1 — Bronze não idempotente:** o notebook 02 lia um caminho fixo e gravava com `mode("append")`, reinsirindo todas as linhas a cada execução (evidência: 10 linhas para 5 chaves distintas por tabela, mesmo `_source_file`).

A raiz é comum: **ausência de identidade de lote**. A correção introduz um `batch_id` único por execução, que simultaneamente identifica a execução, o arquivo e o lote.

---

## 3. Análise técnica (célula a célula)

### 3.1 Notebook `01_api_ingestion` (8 células)

**Célula 1 (markdown)** — Cabeçalho v2: objetivo, estratégia, resultado esperado e nota de domínio. Documenta o mecanismo P2 (`batch_id` embutido no nome do arquivo).

**Célula 2 — Configuração e widgets**

```python
import json, time, random
from datetime import datetime, timezone
from pathlib import PurePosixPath
import requests

dbutils.widgets.text("run_date", datetime.now(timezone.utc).strftime("%Y-%m-%d"))
dbutils.widgets.text("max_locations", "5")
dbutils.widgets.text("page_size", "1000")
run_date = dbutils.widgets.get("run_date")
max_locations = int(dbutils.widgets.get("max_locations"))
page_size = int(dbutils.widgets.get("page_size"))
LANDING = "/Volumes/open_water_analytics/bronze/landing"
```

* Widgets: `run_date` (default: data UTC corrente), `max_locations` (default: 5), `page_size` (default: 1000). O job passa `run_date={{job.start_time.iso_date}}`, `max_locations=5` e `page_size=100` — o contrato de parâmetros permanece idêntico ao pré-v2.
* `LANDING` aponta para o Volume de Landing do Unity Catalog.

**Célula 3 — Cliente HTTP resiliente**

Define `get_json(url, params=None, retries=4, timeout=30)` sobre um `requests.Session` com `User-Agent: OpenWaterAnalytics/1.0`:

* Retentativas (4) com *backoff* exponencial `min(2**attempt, 30)` + jitter (`random.random()/4`) para códigos transitórios (429, 500, 502, 503, 504), respeitando o header `Retry-After` quando presente e numérico;
* `response.raise_for_status()` para erros definitivos;
* Validação de payload (`dict`) — `ValueError("A API não retornou um objeto JSON.")` caso contrário;
* *Politeness delay* de 1 s antes de retornar o payload;
* `requests.Timeout`/`ConnectionError` seguem o mesmo *backoff* e re-levant na última tentativa.

**Célula 4 — Paginação da USGS OGC API**

Percorre `https://api.waterdata.usgs.gov/ogcapi/v0/collections/monitoring-locations/items`:

* `params = {"limit": page_size}` na primeira página;
* Em cada página, extrai `feature.properties` + `geometry.coordinates` (posiciona `longitude`/`latitude` como colunas de primeiro nível) para `raw_locations`;
* Teto de 5.000 localidades por execução;
* Avança via link `rel=next` (OGC); **fallback por `offset`**: se não houver link e a página veio cheia (`len(features) >= page_size`), refaz a requisição com `params = {"limit": min(page_size, 5000-len(raw_locations)), "offset": len(raw_locations)}`.

**Célula 5 — Seleção determinística de estações**

Regras de negócio da seleção:

* Apenas estações `site_type_code`/`site_type == "ST"` (streamgage);
* `monitoring_location_number` (ou `id`) e coordenadas lat/lon obrigatoriamente presentes;
* **Deduplicação por coordenada** arredondada a 6 casas decimais (`set seen`) — evita estações distintas com mesma posição geográfica;
* Ordenação estável por número da localidade e corte em `max_locations` (5);
* `RuntimeError` se nenhuma estação válida for encontrada (falha explícita, sem gravação parcial).

O resultado é **determinístico**: mesmas entradas → mesmas 5 estações, permitindo comparabilidade entre execuções.

**Célula 6 — [v2 | P2] Persistência USGS com `batch_id`**

```python
batch_ts = datetime.now(timezone.utc)
stamp = batch_ts.isoformat()
batch_id = batch_ts.strftime("%Y%m%dT%H%M%S%fZ")
usgs_dir = f"{LANDING}/usgs/ingestion_date={run_date}"
dbutils.fs.mkdirs(usgs_dir)
usgs_path = f"{usgs_dir}/monitoring_locations_{batch_id}.json"
dbutils.fs.put(usgs_path, json.dumps({"extracted_at_utc": stamp, "batch_id": batch_id, "records": selected}, ensure_ascii=False), True)
```

* `batch_id` = timestamp UTC com microssegundos (`20261224T222731492239Z`, por exemplo) — unicidade prática por execução;
* Nome do arquivo: `monitoring_locations_{batch_id}.json` — **um arquivo por execução**;
* Envelope com `extracted_at_utc` (ISO), `batch_id` e `records` (array);
* `overwrite=True` mantido apenas como idempotência da própria execução em retentativas (o nome único impede sobrescrever execuções alheias).

**Célula 7 — [v2 | P2] Previsões Open-Meteo pareadas**

Para cada localidade selecionada, consulta `https://api.open-meteo.com/v1/forecast` com `hourly=temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m`, `forecast_days=1`, `timezone=UTC`. Cada registro carrega `monitoring_location_number`, `monitoring_location_name`, `state_name`, `latitude`, `longitude` e a resposta completa **aninhada** em `weather_response` (as 24 previsões horárias permanecem um struct/array dentro da linha — granularidade horária é papel da Silver). Grava `weather_forecasts_{batch_id}.json` com o **mesmo `batch_id`** do envelope USGS (pareamento dos dois arquivos da execução) e imprime o resumo com caminhos e `batch_id`.

**Célula 8 (markdown)** — Conclusão v2: verificação dos dois arquivos no Volume e registro do `batch_id`.

### 3.2 Notebook `02_bronze_processing` (5 células)

**Célula 1 (markdown)** — Cabeçalho v2 com a estratégia idempotente.

**Célula 2 — Configuração**

```python
from datetime import datetime, timezone
from pyspark.sql import functions as F
from delta.tables import DeltaTable
dbutils.widgets.text("run_date", ...)
run_date = dbutils.widgets.get("run_date")
cat = "open_water_analytics"
landing = "/Volumes/open_water_analytics/bronze/landing"
```

Importa `DeltaTable` (API de MERGE) e centraliza o catálogo em `cat`. Widget `run_date` idêntico ao do notebook 01 (contrato do job preservado).

**Célula 3 — [v2 | P2] Leitura por diretório**

```python
def read_landing(source_dir):
    envelope = spark.read.option("multiLine", True).json(source_dir)
    return (envelope.select(
            F.col("extracted_at_utc").cast("timestamp").alias("_extracted_at"),
            F.regexp_replace(F.col("_metadata.file_path"), r"^(dbfs:|file:)", "").alias("_source_file"),
            F.explode("records").alias("record"))
        .select("_extracted_at", "_source_file", "record.*")
        .withColumn("_ingestion_ts", F.current_timestamp()))

usgs_dir = f"{landing}/usgs/ingestion_date={run_date}"
weather_dir = f"{landing}/open_meteo/ingestion_date={run_date}"
usgs_bronze = read_landing(usgs_dir)
weather_bronze = read_landing(weather_dir)
```

* Lê o **diretório inteiro** `ingestion_date={run_date}` (todos os lotes do dia — antigos e novos), com `multiLine` (envelopes JSON multi-linha);
* `_source_file` = caminho **real** do arquivo via `_metadata.file_path` (o Unity Catalog não suporta `input_file_name()`), normalizado por regex para remover o esquema `dbfs:`/`file:` — formato idêntico aos literais históricos, garantindo compatibilidade com os lotes legados de nome fixo;
* `_extracted_at` = `extracted_at_utc` do envelope (quando a extração ocorreu) — distinto de `_ingestion_ts` (quando a carga na Bronze ocorreu);
* `explode("records")` desaninha os registros do envelope.

**Célula 4 — [v2 | P1] Evolução de schema, validação e MERGE insert-only**

Três blocos em sequência:

**(a) `ensure_column` — criação idempotente da coluna `_extracted_at`:**

```python
def ensure_column(target, col_name, ddl):
    if spark.catalog.tableExists(target) and col_name not in spark.table(target).columns:
        spark.sql(f"ALTER TABLE {target} ADD COLUMN {col_name} {ddl}")

ensure_column(f"{cat}.bronze.usgs_monitoring_locations", "_extracted_at", "TIMESTAMP")
ensure_column(f"{cat}.bronze.open_meteo_forecasts", "_extracted_at", "TIMESTAMP")
```

Necessária porque o compute serverless não suporta `spark.databricks.delta.schema.autoMerge.enabled` (erro `CONFIG_NOT_AVAILABLE.SERVERLESS_DELTA_SCHEMA_AUTO_MERGE_ENABLED`); a coluna aditiva é criada via `ALTER TABLE` apenas se ainda não existir.

**(b) Validação de duplicidades internas (fail-fast):**

```python
usgs_dup = usgs_bronze.groupBy("_source_file", "monitoring_location_number").count().filter("count > 1").count()
weather_dup = weather_bronze.groupBy("_source_file", "monitoring_location_number").count().filter("count > 1").count()
if usgs_dup or weather_dup:
    raise ValueError(f"Duplicatas internas de lote detectadas: usgs={usgs_dup}, weather={weather_dup}")
```

Garante que **nenhum arquivo** traga duas linhas para a mesma chave natural antes de qualquer gravação — se a fonte mudar de contrato, a carga falha explicitamente em vez de corromper a tabela.

**(c) `load_bronze_idempotent` — MERGE insert-only:**

```python
def load_bronze_idempotent(df, target, key_cols):
    if not spark.catalog.tableExists(target):
        df.write.format("delta").mode("overwrite").saveAsTable(target)
    else:
        condition = " AND ".join([f"t.`{c}` = s.`{c}`" for c in key_cols])
        (DeltaTable.forName(spark, target).alias("t")
         .merge(df.alias("s"), condition)
         .whenNotMatchedInsertAll()
         .execute())

load_bronze_idempotent(usgs_bronze, f"{cat}.bronze.usgs_monitoring_locations",
                       ["_source_file", "monitoring_location_number"])
load_bronze_idempotent(weather_bronze, f"{cat}.bronze.open_meteo_forecasts",
                       ["_source_file", "monitoring_location_number"])
```

* **Chave de merge por fonte:** (`_source_file`, `monitoring_location_number`) para ambas as tabelas. A granularidade está documentada no próprio código: USGS = 1 linha por localidade por lote; Open-Meteo na Bronze = 1 linha por localidade por lote (previsões horárias **aninhadas** em `weather_response` — o desaninhamento por hora, com `posexplode`, é responsabilidade da Silver). O comentário alerta: se a Bronze um dia achatasse a granularidade horária, a chave deveria incluir o horário de previsão.
* **Sem `whenMatched`** (insert-only): linhas já existentes nunca são alteradas nem duplicadas — reprocessar um arquivo já ingerido é **no-op** exato; arquivo novo (novo `_source_file`) entra **inteiro** como lote independente.
* Primeira criação da tabela mantém o comportamento original (`saveAsTable` overwrite).
* `display` final: contagem por `_source_file` para ambas as tabelas como evidência de execução.

**Célula 5 (markdown)** — Conclusão v2, incluindo a decisão explícita de **preservar** as duplicatas históricas legadas (10 linhas / 5 entidades por tabela) e adiar a limpeza para uma etapa futura com aprovação específica.

---

## 4. Implementação técnica — mecanismos P1/P2

### 4.1 Identificação de lotes por `batch_id`

O `batch_id` nasce na célula 6 do notebook 01 (`strftime("%Y%m%dT%H%M%S%fZ")`, UTC com microssegundos) e cumpre três papéis sem estado adicional: **identifica a execução**, **compõe o nome dos dois arquivos** e **viaja dentro do envelope** (`batch_id`). O `_source_file` da Bronze carrega o nome — logo o `batch_id` — transitivamente, formando a cadeia de rastreabilidade execução → arquivo → registros. O mesmo `batch_id`pareia `monitoring_locations_{batch_id}.json` e `weather_forecasts_{batch_id}.json`.

Escolha sobre alternativas (documentada em `docs/correcoes_p1_p2/proposta_correcao_p1_p2.md`): UUID4 (não ordenável, rastreabilidade fraca), hash de conteúdo (**reprovado**: confundiria nova extração com conteúdo idêntico com replay do mesmo lote) e tabela de controle de lotes (estado e sincronização desnecessários).

### 4.2 Preservação dos arquivos Landing

Nome único por execução ⇒ `dbutils.fs.put(..., True)` só pode sobrescrever o arquivo **da própria execução** (útil em retentativa). Arquivos de execuções anteriores são imutáveis por construção. A organização por fonte e data (`/{usgs|open_meteo}/ingestion_date=YYYY-MM-DD/`) foi preservada.

### 4.3 Leitura dos JSON e identificação de origem

`spark.read.option("multiLine", True).json(diretório)` lê todos os envelopes do dia; `_metadata.file_path` fornece o caminho real, normalizado por `regexp_replace(..., r"^(dbfs:|file:)", "")` para o formato canônico `/Volumes/...` — idêntico aos literais `_source_file` históricos (comprovação do teste T4). A leitura de diretório é o que permite ao notebook 02 ver **lotes novos e antigos** sem parâmetros adicionais.

### 4.4 Metadados de ingestão

| Coluna | Origem | Semântica |
|---|---|---|
| `_extracted_at` (TIMESTAMP) | `extracted_at_utc` do envelope | Momento da **extração** na API |
| `_ingestion_ts` (TIMESTAMP) | `F.current_timestamp()` na leitura | Momento da **carga** na Bronze |
| `_source_file` (STRING) | `_metadata.file_path` normalizado | Caminho do arquivo/lote de origem |

`_ingestion_ts` e `_source_file` existiam no v1 e foram preservados; `_extracted_at` é aditiva (criada por `ensure_column`).

### 4.5 Idempotência e MERGE insert-only

O critério de duplicidade é o **arquivo** (`_source_file`), não o conteúdo: replay do mesmo lote → todas as linhas encontram correspondência na condição de merge → zero inserções; nova extração → `_source_file` inédito → `whenNotMatchedInsertAll` insere o lote inteiro. O MERGE é **transacional** (ou o lote entra completo ou não entra), e a ausência de `whenMatched` protege o histórico contra alterações. A atomicidade é a vantagem sobre a alternativa avaliada (anti-join + append), que deixaria janela de corrida entre verificação e gravação.

### 4.6 Tratamento de erros e limitações do Databricks Serverless

Erros reais encontrados e corrigidos durante a implementação (registrados como parte do protocolo de teste):

| # | Erro | Causa | Correção adotada |
|---|---|---|---|
| 1 | `UC_COMMAND_NOT_SUPPORTED.WITH_RECOMMENDATION`: `input_file_name` não suportado no Unity Catalog | Função bloqueada em UC/shared serverless | Substituição por `F.col("_metadata.file_path")`; formato retornado (`dbfs:/Volumes/...`) verificado empiricamente antes da troca — a normalização regex existente produz exatamente os literais históricos |
| 2 | `CONFIG_NOT_AVAILABLE.SERVERLESS_DELTA_SCHEMA_AUTO_MERGE_ENABLED` | `spark.databricks.delta.schema.autoMerge.enabled` indisponível no serverless | `ensure_column` com `ALTER TABLE ... ADD COLUMN _extracted_at TIMESTAMP` (idempotente) antes do MERGE |

Além disso, o notebook 01 mantém as resiliências do v1: retentativas com backoff exponencial + jitter, `Retry-After`, timeout de 30 s, validação de payload e fail-fast na seleção de estações.

---

## 5. Fluxo de dados

```mermaid
flowchart TD
    A[Job 533699613715352<br/>tarefa ingestion] --> B[01_api_ingestion<br/>widgets: run_date, max_locations=5, page_size]
    B --> C[USGS OGC API<br/>paginação rel=next + offset]
    B --> D[Open-Meteo Forecast API<br/>1 req/localidade, timezone UTC]
    C --> E[Seleção ST determinística<br/>dedup por coordenada 6dp, top 5]
    E --> F["batch_id = UTC µs<br/>(ex.: 20261224T222731492239Z)"]
    D --> F
    F --> G["Landing (Volume)<br/>/bronze/landing/usgs/ingestion_date=RUN_DATE/<br/>monitoring_locations_BATCHID.json"]
    F --> H["/bronze/landing/open_meteo/ingestion_date=RUN_DATE/<br/>weather_forecasts_BATCHID.json"]
    G --> I[02_bronze_processing<br/>tarefa bronze, widget run_date]
    H --> I
    I --> J[read_landing: leitura do DIRETÓRIO<br/>multiLine, explode records,<br/>_source_file=_metadata.file_path,<br/>_extracted_at, _ingestion_ts]
    J --> K[Validação duplicatas intralote<br/>groupBy _source_file + chave natural, fail-fast]
    K --> L[ensure_column<br/>ALTER TABLE ADD _extracted_at se ausente]
    L --> M["MERGE insert-only<br/>por (_source_file, monitoring_location_number)<br/>t.bronze.usgs_monitoring_locations"]
    L --> N["MERGE insert-only<br/>t.bronze.open_meteo_forecasts"]
    M --> O[Evidência: display count por _source_file]
    N --> O
    O --> P[03_silver → 04_gold → 05_delta_governance<br/>(fora do escopo)]
```

Ponto-chave do desenho: a Landing é o **ponto de comunicação** entre os dois notebooks — o 01 escreve imutável e único por execução; o 02 lê tudo do dia e deduplica por arquivo na gravação.

---

## 6. Testes e validações

T1–T5 foram executados em modo **interativo** em 2026-12-24; T6–T7 foram executados via Workflow em 2026-12-28 (job 533699613715352, run **378977879179260**, SUCCESS). A execução de entrega posterior está registrada na seção 10: run `875368939937998` (30/12/2026, SUCCESS, 186,7 s, 5/5 tarefas). Baseline histórico coletado antes da implementação: Bronze 10/10 (1 grupo `_source_file` legado), Silver 5/120, Gold 5/120/5, Landing com 2 arquivos legados.

### Testes executados e aprovados

| # | Teste | Evidência real |
|---|---|---|
| T1 | Unicidade dos arquivos Landing | 3 execuções do notebook 01 geraram 3 pares distintos: `20261224T221950750856Z`, `20261224T222128395319Z`, `20261224T222731492239Z`; listagem do Volume confirma 4 arquivos por fonte (legados preservados, ~7,4–8,1 KB por envelope) |
| T2 | Idempotência no replay | Reexecução do notebook 02 sem nova ingestão: grupos e contagens idênticos (MERGE não inseriu nada) |
| T3 | Nova extração preservada | Cada lote novo entrou com +5 linhas e `_source_file` próprio; Bronze final 25/25 com 4 grupos (legado 10 + 3×5); duplicatas por (lote, chave natural) nos lotes novos = **0** |
| T4 | Compatibilidade com legado | Lote legado (`monitoring_locations.json`) **não** reingerido: contagem 10 → 10; normalização de `_metadata.file_path` casou exatamente com os literais históricos |
| T5 | Metadados e rastreabilidade | `_ingestion_ts` e `_source_file` sem nulos (25/25 linhas por tabela); `batch_id` derivado do nome do arquivo = `batch_id` do envelope em **3/3** pares, nas duas fontes; Silver 5/120 e Gold 5/120/5 recontados e inalterados; definição do job reconsultada via API e inalterada (5 tarefas, mesmos parâmetros, `max_concurrent_runs=1`, sem schedule) |
| T6 | Efeito a jusante (Silver/Gold) | Pelo run 378977879179260: `silver.dim_monitoring_location` 5 (MERGE atualiza valores); `silver.fact_weather_forecast` 120 → **240** (novo dia de previsão: +5 localidades × 24 h); `gold.dim_location` 5; `gold.fact_weather_forecast` 240; `gold.agg_weather_daily` 5 → **10** (5 localidades × 2 dias) — crescimento incremental esperado, sem quebra de schema e sem duplicação |
| T7 | Workflow de ponta a ponta | Job 533699613715352, run **378977879179260** (2026-12-28, 14:41:20–14:44:20 UTC, ~181 s): **SUCCESS na primeira tentativa**, 5/5 tarefas — ingestion 83 s, bronze 26 s, silver 20 s, gold 16 s, delta_governance 22 s; parâmetros inalterados (`max_locations=5`, `page_size=100`, `run_date` dinâmico → 2026-12-28); novo lote único do dia `20261228T144223449444Z` na Landing; Bronze 25 → **30/30** (5 grupos por tabela), zero duplicatas intralote, `_extracted_at` populado no lote novo |

A validação fail-fast de duplicatas intralote também foi exercitada (contagens 0/0 em todas as execuções).

### Testes não executados

* **T8/T9** — simulações de falha no processamento Bronze/Silver permanecem não executadas. O cenário de falha parcial da ingestão (USGS responde e Open-Meteo falha) foi exercitado separadamente em T-PARCIAL, com aprovação.

(T6 e T7 foram aprovados em 2026-12-28, conforme a tabela acima.)

### Limitações conhecidas

* `_extracted_at`: backfill concluído para os dois primeiros lotes v2 (10 linhas por tabela; 20 no total), com valores iguais aos envelopes e 0 divergências. Permanecem NULL apenas os 10 registros do lote legado por tabela, pois não há envelope original disponível para recuperar o timestamp.
* As **duplicatas históricas** do período pré-correção (10 linhas / 5 chaves por tabela, mesmo `_source_file` legado) foram deliberadamente **preservadas** (restrição de não exclusão); a limpeza é etapa futura com aprovação específica.
* O cenário parcial de ingestão foi testado em T-PARCIAL: uma falha da Open-Meteo após resposta da USGS não grava nenhum dos dois envelopes. As simulações de falha durante o processamento Bronze/Silver (T8/T9) não foram executadas; não devem ser descritas como comprovadas empiricamente.

### Pendências

1. Decisão sobre eventual limpeza das duplicatas históricas da Bronze (preservadas deliberadamente; sem exclusão realizada);
2. Formalização da política de retenção/arquivamento da Landing (histórico preservado; nenhuma exclusão executada).

---

## 7. Dependências e integração

**Consome:**

* USGS OGC API (`api.waterdata.usgs.gov`) e Open-Meteo Forecast API (`api.open-meteo.com`) — redes externas;
* Volume `/Volumes/open_water_analytics/bronze/landing` (UC).

**Produz:**

* Arquivos de Landing por execução (padrão `{usgs|open_meteo}/ingestion_date={run_date}/{monitoring_locations|weather_forecasts}_{batch_id}.json`);
* Tabelas Delta gerenciadas: `open_water_analytics.bronze.usgs_monitoring_locations` (48 colunas, incl. `_extracted_at`, `_source_file`, `_ingestion_ts`) e `open_water_analytics.bronze.open_meteo_forecasts` (9 colunas, com `weather_response` aninhado).

**Integração com o Workflow (job 533699613715352):**

* Tarefa `ingestion` (notebook 01) recebe `run_date={{job.start_time.iso_date}}`, `max_locations=5`, `page_size=100`;
* Tarefa `bronze` (notebook 02) recebe `run_date={{job.start_time.iso_date}}`;
* A DAG, os parâmetros e o bundle **não foram alterados** pela correção — verificado por consulta à API de jobs após a implementação.

**Integração a jusante:**

* `03_silver_transformation` consome as duas tabelas Bronze selecionando colunas explicitamente, portanto **não** é afetado pela coluna aditiva `_extracted_at`; realiza o desaninhamento horário de `weather_response` e deduplicação determinística por chave de negócio. No estado final de 30/12, a Silver contém dimensão com 5 linhas e fato com 360 linhas; a correção de deduplicação utiliza `row_number()` ordenado por `_ingestion_ts DESC, _source_file DESC`.

**Artefatos de referência:** `docs/correcoes_p1_p2/` (proposta A–G, notebooks v2 e originais v1 preservados para diff), `docs/relatorio_auditoria_tecnica.md` (auditoria que motivou a correção).

---

## 8. Considerações técnicas

**Decisões arquiteturais:**

1. **Arquivo como identidade de lote** — duplicidade por `_source_file`, não por conteúdo: uma nova extração com dados idênticos ainda é um lote novo (requisito de preservação de histórico), enquanto o replay do mesmo arquivo é no-op exato.
2. **MERGE insert-only sem `whenMatched`** — protege o histórico (nenhuma linha existente é alterada), é transacional e idiomático em Delta Lake; a alternativa anti-join + append foi descartada por não ser atômica.
3. **Chave natural por granularidade** — (`_source_file`, `monitoring_location_number`) reflete a granularidade real de ambas as fontes na Bronze; o risco de chave simplificada indevida foi avaliado e documentado (horas permanecem aninhadas na Bronze).
4. **Evolução aditiva de schema** — `_extracted_at` via `ALTER TABLE` idempotente, em vez de `autoMerge` (indisponível no serverless), mantendo compatibilidade com leitores existentes.
5. **Zero acoplamento com a orquestração** — nenhuma mudança de widget, parâmetro ou DAG; a correção é invisível para o job e para os notebooks 03–05.

**Limitações:**

* Duas execuções simultâneas do notebook 02 fora do job poderiam competir (o job é serial por `max_concurrent_runs=1`; uso interativo concorrente é desencorajado);
* A leitura por diretório assume que o diretório do dia contém apenas envelopes JSON do pipeline (um arquivo estranho quebraria a leitura — mitigação futura: filtro por glob `*.json`);
* Sem tabela de controle de lotes: o ledger é a própria Landing (suficiente para o porte atual do projeto).

**Oportunidades de evolução:**

* Decisão sobre a limpeza opcional das duplicatas históricas da Bronze, preservadas por decisão;
* Arquivamento/limpeza gradual da Landing por retenção (ex.: manter N lotes por data);
* Tabelas de propriedades Delta e otimização (feitas no notebook 05, fora do escopo);
* Métrica de frescor por `_extracted_at` em dashboards de monitoramento do pipeline.

---

## 9. Conclusão

Os notebooks `01_api_ingestion` e `02_bronze_processing` formam a fronteira de entrada do pipeline Open Water Analytics: o primeiro transforma APIs públicas em **lotes brutos imutáveis e rastreáveis** na Landing (correção P2 — `batch_id` único por execução, sem sobrescrita); o segundo converte esses lotes em **tabelas Bronze idempotentes** (correção P1 — leitura por diretório, metadados de auditoria, validação fail-fast e MERGE insert-only). Juntos, eles eliminam as duas fragilidades críticas apontadas pela auditoria sem alterar o contrato de orquestração, os notebooks a jusante ou qualquer objeto do Unity Catalog, e estabelecem a cadeia de rastreabilidade **execução → `batch_id` → arquivo → `_source_file` → registro Bronze**, verificada empiricamente pelos testes T1–T5. O backfill de `_extracted_at` foi executado nos lotes v2 para os quais havia envelope disponível; os registros legados permanecem sem timestamp recuperável. A decisão sobre eventual limpeza histórica da Bronze permanece separada do comportamento operacional e não foi executada.


---

## 10. Atualização de finalização — 29 e 30/12/2026

Esta seção complementa as evidências históricas das seções anteriores. Os resultados de 24 e 28/12 permanecem preservados como registros das etapas em que foram observados.

### 10.1 Refinamento de ingestão — persistência somente após extração completa

O notebook `01_api_ingestion` e o módulo de referência `src/extraction/pipeline.py` foram atualizados para a versão v3. A sequência passa a extrair e validar a resposta da USGS e as previsões Open-Meteo para as localidades selecionadas antes de gravar qualquer envelope na Landing. Os dois arquivos são persistidos com o mesmo `batch_id` somente após ambas as fontes responderem corretamente.

O teste controlado T-PARCIAL simulou a situação em que a USGS responde e a Open-Meteo falha: **nenhum arquivo JSON foi gravado para o lote incompleto**. A versão v3 foi posteriormente executada no Workflow final de 30/12.

### 10.2 Backfill de `_extracted_at`

Em 29/12/2026 foi executado MERGE UPDATE-only para recuperar `_extracted_at` dos dois primeiros lotes v2 que possuíam envelopes disponíveis. Foram atualizadas 10 linhas por tabela (20 no total), sem inserções ou exclusões; os timestamps coincidiram com os valores dos envelopes, com zero divergências. O lote legado permanece com 10 registros por tabela sem `_extracted_at`, pois não há envelope original disponível. Nenhuma limpeza das duplicatas históricas foi executada.

### 10.3 Deduplicação determinística na Silver

Em 30/12/2026, o notebook `03_silver_transformation` foi refinado para substituir `dropDuplicates` por seleção determinística via `row_number()`, particionada pelas chaves de negócio e ordenada por `_ingestion_ts DESC, _source_file DESC`. A validação por `EXCEPT` bidirecional apresentou zero divergências, confirmando a estabilidade do resultado nas execuções comparadas.

### 10.4 Execuções de Workflow após os refinamentos

Job `533699613715352`:

| Run ID | Data | Duração | Estado |
|---|---|---:|---|
| `117857911756924` | 30/12/2026 | 181 s | SUCCESS, 5/5 tarefas |
| `875368939937998` | 30/12/2026 | 186,7 s | SUCCESS, 5/5 tarefas — execução de entrega |

Na execução de entrega, as tarefas tiveram as seguintes durações: ingestion 87 s, bronze 29 s, silver 26 s, gold 20 s e delta_governance 23 s.

Estado validado após o run `875368939937998`:

- Landing: 14 arquivos JSON, correspondentes a 7 pares por `batch_id`; lote mais recente `20261230T193323297843Z`.
- Bronze: 40 registros por tabela, 7 lotes rastreáveis e nenhum lote sem par.
- Silver: dimensão com 5 registros e fato com 360 chaves únicas; 24 horários por localidade/dia e zero registros órfãos.
- Gold: dimensão 5, fato 360 e agregado diário 15; consistência Silver→Gold e recálculo do agregado sem divergências.
- Unity Catalog: comentários em 7/7 tabelas e 95/95 colunas.
- Governança Delta: Time Travel funcional; nenhuma operação destrutiva; VACUUM não executado. OPTIMIZE foi chamado, mas não gerou commit de compactação no cenário de tabela com arquivo único.

### 10.5 Estado das pendências

- **Concluídos:** P1/P2, refinamento de ingestão descrito em 10.1, backfill parcial tecnicamente possível descrito em 10.2, e deduplicação determinística na Silver descrita em 10.3.
- **Não executados:** testes de falha no processamento Bronze/Silver (T8/T9); VACUUM; limpeza das duplicatas históricas da Bronze.
- **Evoluções não aplicadas:** formalização definitiva da retenção da Landing, ampliação do horizonte meteorológico além de `forecast_days=1`, agendamento automático do Job e integração efetiva dos módulos `src/` ao Workflow.

### 10.6 Publicação dos artefatos

A versão final do notebook 01 v3, notebook 03 com deduplicação determinística, módulo `src/extraction/pipeline.py` v3 e documentação atualizada foi publicada na branch `main` do repositório GitHub em 30/12/2026. O commit de publicação dos artefatos é `5b72d2361b76d792c308a8df63f733e1af3b26d7`. A atualização deste relatório ocorre após essa publicação.
