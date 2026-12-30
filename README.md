# Open Water Analytics — FT03 Engenharia de Dados

Pipeline de dados de ponta a ponta no Databricks: extração de duas APIs públicas via REST, Landing em Unity Catalog Volume, arquitetura Medalhão (Bronze → Silver → Gold) sobre Delta Lake, governança de dados e orquestração com Databricks Workflows. Projeto executado e validado de ponta a ponta (execuções comprovadas em 28/12/2026 e 30/12/2026 — finalização: run `875368939937998`, SUCCESS, 5/5 tarefas).

**Tecnologias:** Python · PySpark · Spark SQL · Delta Lake · Databricks Free Edition (compute serverless) · Unity Catalog · Databricks Workflows · Declarative Automation Bundle (DAB) · Git/GitHub.

## 1. Apresentação do projeto

O Open Water Analytics é o projeto avaliativo FT03 de Engenharia de Dados. Ele automatiza a coleta do cadastro de localidades de monitoramento da USGS e das previsões meteorológicas horárias da Open-Meteo para cinco estações selecionadas (streamgages — tipo `ST`), preserva o histórico bruto de cada extração e refina os dados até um modelo analítico dimensional consultável por SQL/BI.

O repositório local é `Open-Water-Analytics-Databricks` (GitHub) e contém os notebooks (`notebooks/`), a definição do Workflow (`workflows/`, via DAB), módulos Python de referência (`src/`) e a documentação técnica (`docs/`).

## 2. Objetivo e problema abordado

**Objetivo:** disponibilizar, de forma automatizada, rastreável e idempotente, previsões meteorológicas horárias por localidade de monitoramento USGS, com modelo analítico por localidade, hora e dia.

**Problema:** APIs públicas não versionam dados para o consumidor — sem um pipeline, cada nova extração sobrescreveria a anterior e não haveria histórico, rastreabilidade nem governança. O pipeline resolve isso com: lotes brutos imutáveis na Landing (identificados por `batch_id`), tabelas Delta com histórico (Time Travel), carga idempotente na Bronze (MERGE insert-only), deduplicação por chaves naturais na Silver e modelo dimensional na Gold.

**Limite de interpretação:** este conjunto **não contém medições de qualidade da água**. A USGS fornece o *cadastro* de localidades e a Open-Meteo a *previsão meteorológica*; o cruzamento é espacial/temporal, não causal.

## 3. Fontes de dados

* **USGS Water Data API (OGC API — Monitoring Locations):** endpoint `https://api.waterdata.usgs.gov/ogcapi/v0/collections/monitoring-locations/items`. Retorna features GeoJSON com `properties` (número, nome, estado, tipo de estação etc.) e `geometry` (coordenadas). O pipeline filtra estações `ST` (streamgages) com coordenadas válidas e distintas.
* **Open-Meteo Forecast API:** endpoint `https://api.open-meteo.com/v1/forecast`, chamado uma vez por localidade selecionada com `hourly = temperature_2m, relative_humidity_2m, precipitation, wind_speed_10m`, `forecast_days = 1` e `timezone = UTC`. Retorna **previsões** horárias, não medições históricas.

## 4. Justificativa da escolha das APIs

* **Públicas e gratuitas, sem chave de API** — reprodutibilidade total, adequada ao Databricks Free Edition e ao contexto educacional/avaliativo.
* **Padrões consolidados e documentação aberta** — USGS expõe OGC API com paginação `rel=next`; Open-Meteo tem contrato REST simples e estável.
* **Complementaridade semântica** — cadastro espacial (USGS) + previsão temporal (Open-Meteo) permitem o cruzamento localidade × hora/dia exigido pelo modelo analítico.
* **Limites de uso generosos** — suficientes para o volume do projeto (5 localidades × 24 registros horários por execução), com resiliência (retries/backoff) para respeitar eventuais limitações.

## 5. Arquitetura geral

Arquitetura Medalhão com quatro estágios de persistência, orquestrada por um Workflow sequencial de cinco tarefas (uma por notebook 01–05):

1. **Landing** (Unity Catalog Volume): envelopes JSON brutos imutáveis, um par de arquivos por execução, organizados por fonte e data (`ingestion_date=YYYY-MM-DD`).
2. **Bronze** (Delta): dados crus desaninhados + metadados de auditoria (`_source_file`, `_ingestion_ts`, `_extracted_at`), carga idempotente por MERGE insert-only.
3. **Silver** (Delta): tipagem, limpeza, desaninhamento horário, validações de qualidade e MERGE por chaves naturais.
4. **Gold** (Delta): modelo dimensional — dimensão de localidade, fato horária e agregado diário — reconstruído a cada execução.

Registros de decisão: [`docs/architecture/architecture.md`](docs/architecture/architecture.md) e [`docs/architecture/adr-002-databricks-medallion.md`](docs/architecture/adr-002-databricks-medallion.md).

## 6. Diagrama da arquitetura

```mermaid
flowchart TD
    A["USGS Water Data OGC API — monitoring-locations"]
    B["Open-Meteo Forecast API — previsões horárias"]
    subgraph WF["Databricks Workflow — Job 533699613715352 (ONE_TIME)"]
        T1["tarefa ingestion — notebook 01_api_ingestion"]
        T2["tarefa bronze — notebook 02_bronze_processing"]
        T3["tarefa silver — notebook 03_silver_transformation"]
        T4["tarefa gold — notebook 04_gold_analytics"]
        T5["tarefa delta_governance — notebook 05_delta_governance"]
        T1 --> T2 --> T3 --> T4 --> T5
    end
    subgraph UC["Unity Catalog — catálogo open_water_analytics"]
        V["Volume bronze.landing — envelopes JSON por batch_id"]
        BR["Delta — bronze.usgs_monitoring_locations / bronze.open_meteo_forecasts"]
        SV["Delta — silver.dim_monitoring_location / silver.fact_weather_forecast"]
        GD["Delta — gold.dim_location / gold.fact_weather_forecast / gold.agg_weather_daily"]
    end
    A --> T1
    B --> T1
    T1 -- "2 arquivos por execução" --> V
    V -- "leitura do diretório ingestion_date" --> T2
    T2 -- "MERGE insert-only" --> BR
    BR --> T3
    T3 -- "MERGE upsert por chaves naturais" --> SV
    SV --> T4
    T4 -- "reconstrução overwrite" --> GD
    GD --> T5
    T5 -- "OPTIMIZE + comentários UC" --> GD
    GD --> C["Consumo SQL / BI / dashboards"]
```

## 7. Camadas

| Camada | Armazenamento | Conteúdo | Gravação |
|---|---|---|---|
| **Landing** | Volume `/Volumes/open_water_analytics/bronze/landing/{usgs,open_meteo}/ingestion_date=.../` | Envelopes JSON brutos `{extracted_at_utc, batch_id, records}` — imutáveis, um par de arquivos por execução | `dbutils.fs.put` (nome único por `batch_id`) |
| **Bronze** | Tabelas Delta gerenciadas `bronze.usgs_monitoring_locations`, `bronze.open_meteo_forecasts` | Dados crus desaninhados + `_source_file`, `_ingestion_ts`, `_extracted_at` | MERGE insert-only por `(_source_file, monitoring_location_number)` |
| **Silver** | `silver.dim_monitoring_location`, `silver.fact_weather_forecast` | Dados tipados, limpos, validados, granularidade localidade × hora | MERGE upsert por chaves naturais |
| **Gold** | `gold.dim_location`, `gold.fact_weather_forecast`, `gold.agg_weather_daily` | Modelo dimensional: dimensão, fato horária e agregado diário | Reconstrução overwrite a cada execução |

## 8. Tecnologias utilizadas

| Tecnologia | Uso no projeto |
|---|---|
| Python (`requests`, `json`, `datetime`) | Cliente HTTP resiliente e persistência dos envelopes na ingestão |
| PySpark / Spark SQL | Processamento distribuído, desaninhamento, joins, agregações |
| Delta Lake (`DeltaTable` API) | MERGE insert-only/upsert, DESCRIBE HISTORY, Time Travel, OPTIMIZE, comentários |
| Databricks Free Edition | Plataforma (compute serverless / Spark Connect) |
| Unity Catalog | Catálogo `open_water_analytics`, schemas `bronze`/`silver`/`gold`, Volume de Landing, governança de metadados |
| Databricks Workflows | Job de 5 tarefas sequenciais (`max_concurrent_runs=1`) |
| Declarative Automation Bundle | `databricks.yml` + `workflows/open_water_analytics_job.yml` (definição como código) |
| Git / GitHub | Versionamento do repositório `Open-Water-Analytics-Databricks` |
| Medalhão | Padrão de arquitetura em camadas |

## 9. Estrutura de diretórios

```text
Open-Water-Analytics-Databricks/
├── README.md
├── README-DEPLOY.md            # instruções de deploy do DAB
├── .gitignore
├── databricks.yml              # raiz do bundle
├── workflows/
│   ├── open_water_analytics_job.yml   # definição do Job (5 tarefas)
│   └── workflow_definition.json       # referência da DAG
├── notebooks/
│   ├── 00_setup/00_environment_setup
│   ├── 01_ingestion/01_api_ingestion
│   ├── 02_bronze/02_bronze_processing
│   ├── 03_silver/03_silver_transformation
│   ├── 04_gold/04_gold_analytics
│   └── 05_governance/05_delta_governance
├── src/                        # módulos Python de referência (não usados pelo Workflow)
│   ├── extraction/  (api_client.py, usgs_client.py, open_meteo_client.py, pipeline.py)
│   ├── transformation/  (silver.py, gold.py)
│   └── quality/  (validation.py)
└── docs/
    ├── RELATORIO_FINAL_FT03.md
    ├── IMPLEMENTATION_STATUS.md
    ├── relatorio_auditoria_tecnica.md
    ├── relatorio_tecnico_ingestao_bronze_p1_p2.md
    ├── architecture/  (architecture.md, adr-002-databricks-medallion.md)
    ├── data_dictionary/data_dictionary.md
    └── correcoes_p1_p2/  (proposta, estratégia, v1 originais, v2 propostos)
```

> Observação: as tarefas do Workflow implantado são `notebook_task` — os módulos `src/` permanecem no repositório como referência modular e não são executados pelo job.

## 10. Notebooks e responsabilidades

| Notebook | Camada | Responsabilidade |
|---|---|---|
| `00_environment_setup` | Setup | Criação/validação do catálogo `open_water_analytics`, schemas `bronze`/`silver`/`gold` e Volume `bronze.landing` |
| `01_api_ingestion` | Ingestão | Cliente HTTP resiliente, paginação USGS, seleção determinística de 5 estações ST, Open-Meteo por localidade, envelopes JSON na Landing com `batch_id` único por execução |
| `02_bronze_processing` | Bronze | Leitura de todos os envelopes do diretório da data, metadados de auditoria, validação fail-fast de duplicatas intralote, MERGE insert-only idempotente |
| `03_silver_transformation` | Silver | Tipagem e limpeza, desaninhamento horário (posexplode), validações de qualidade, MERGE upsert por chaves naturais |
| `04_gold_analytics` | Gold | Modelo dimensional: `dim_location`, `fact_weather_forecast` e `agg_weather_daily` (reconstrução overwrite) |
| `05_delta_governance` | Governança | DESCRIBE HISTORY, Time Travel (versionAsOf), OPTIMIZE e comentários de tabela/coluna no Unity Catalog |

Documentação aprofundada de 01/02 (correções P1/P2): [`docs/relatorio_tecnico_ingestao_bronze_p1_p2.md`](docs/relatorio_tecnico_ingestao_bronze_p1_p2.md).

## 11. Processo de ingestão e tratamento de falhas

* `requests.Session` com `User-Agent` próprio e timeout de 30 s por requisição.
* Até 4 retentativas para falhas transitórias (HTTP 429, 500, 502, 503, 504), com backoff exponencial `min(2^attempt, 30)` + jitter; o header `Retry-After` é respeitado quando presente.
* `Timeout` e `ConnectionError` seguem o mesmo esquema de backoff e re-levantam na última tentativa.
* Validação do payload (deve ser objeto JSON) e `raise_for_status()` para erros definitivos.
* **Fail-fast na seleção:** se nenhuma estação ST válida for encontrada, a execução falha explicitamente antes de gravar qualquer arquivo.
* **Persistência após extração completa (P8):** as duas APIs são consultadas e validadas antes da gravação dos envelopes. Se a Open-Meteo falhar, nenhum arquivo parcial USGS é persistido. Os dois arquivos são gravados com o mesmo `batch_id`; `overwrite=True` só pode afetar o arquivo da própria execução (segurança em retentativas).

## 12. Estratégia de paginação

* USGS OGC API: avanço via link `rel=next` de cada página; **fallback por `offset`** quando a página retorna cheia sem link (requisição com `limit` + `offset` acumulado).
* Teto de segurança de 5.000 localidades por execução.
* `page_size` configurável por widget (100 no job; 1.000 no default interativo).

## 13. Identificação de lotes e rastreabilidade

* `batch_id` = timestamp UTC com microssegundos (ex.: `20261228T144223449444Z`), gerado uma vez por execução.
* O `batch_id` compõe o **nome dos dois arquivos** da execução e viaja **dentro do envelope** — o par USGS/Open-Meteo de uma execução fica pareado.
* Na Bronze, `_source_file` (caminho real do arquivo, de `_metadata.file_path` normalizado) carrega o `batch_id` transitivamente: cadeia **execução → arquivo → registro**.
* `_extracted_at` = momento da extração na API (do envelope); `_ingestion_ts` = momento da carga na Bronze.

## 14. Idempotência da Bronze

* O notebook 02 lê **todos os envelopes do diretório** `ingestion_date={run_date}` (lotes novos e antigos).
* Validação fail-fast: duplicatas internas de lote por `(_source_file, monitoring_location_number)` abortam a carga antes de qualquer gravação.
* Gravação por **MERGE insert-only** (`whenNotMatchedInsertAll`, sem `whenMatched`) por `(_source_file`, `monitoring_location_number`): reprocessar um arquivo já ingerido é no-op exato; arquivo novo entra como lote independente; linhas existentes nunca são alteradas.
* Coluna aditiva `_extracted_at` criada por `ALTER TABLE` idempotente (o compute serverless não suporta `spark.databricks.delta.schema.autoMerge.enabled`).
* Contexto e evidências: auditoria P1/P2 em [`docs/relatorio_auditoria_tecnica.md`](docs/relatorio_auditoria_tecnica.md) e [`docs/correcoes_p1_p2/`](docs/correcoes_p1_p2).

## 15. Transformações da Silver

* **Dimensão** (`dim_monitoring_location`): casts (`location_id` string), `trim`/`upper` em textos, coordenadas `double` validadas entre −90/90 e −180/180, deduplicação determinística por `location_id` (prevalece o lote mais recente — correção P9, 30/12/2026).
* **Fato** (`fact_weather_forecast`): desaninhamento do `weather_response.hourly` com `posexplode` dos horários e `element_at` alinhado por índice — uma linha por localidade × hora UTC (`forecast_time_utc`, `temperature_2m`, `relative_humidity_2m`, `precipitation_mm`, `wind_speed_10m`), com deduplicação determinística por `(location_id, forecast_time_utc)` (P9).
* **Validações fail-fast:** chaves nulas, coordenadas inválidas e duplicatas por `(location_id, forecast_time_utc)` abortam a execução.
* **Deduplicação determinística (P9):** `row_number()` com janela por chave natural e ordenação `_ingestion_ts DESC, _source_file DESC`; prevalece o snapshot mais recente, evitando a escolha arbitrária de `dropDuplicates`.
* **Carga:** MERGE upsert (`whenMatchedUpdateAll` + `whenNotMatchedInsertAll`) por `location_id` (dimensão) e `(location_id, forecast_time_utc)` (fato) — nova extração adiciona o novo dia de previsão sem duplicar o existente.

## 16. Modelo analítico Gold

* `gold.dim_location` — dimensão de localidade (5 registros).
* `gold.fact_weather_forecast` — fato em granularidade localidade × hora, enriquecida com `forecast_date`.
* `gold.agg_weather_daily` — agregado por localidade × dia com `avg_temperature_c`, `avg_relative_humidity_pct`, `total_precipitation_mm`, `avg_wind_speed_kmh` e `hours_with_precipitation`.
* Reconstrução a cada execução (`mode=overwrite` com `overwriteSchema`), garantindo o estado consistente com a Silver.
* Perguntas atendidas: temperatura média prevista por localidade/dia, precipitação acumulada, horas com precipitação e comparação de umidade/vento entre localidades.
* Dicionário de dados: [`docs/data_dictionary/data_dictionary.md`](docs/data_dictionary/data_dictionary.md).

## 17. Delta Lake e governança

* **Histórico:** `DESCRIBE HISTORY` evidencia cada versão (CREATE, MERGE, overwrite, OPTIMIZE).
* **Time Travel:** leitura de versões anteriores via `versionAsOf` — nenhuma gravação destrutiva é feita.
* **OPTIMIZE:** executado na tabela Gold de agregado; no volume atual (tabela de arquivo único) a compactação é um no-op e não gera commit no histórico Delta — registrado com honestidade. VACUUM deliberadamente não executado (histórico/Time Travel preservados).
* **Comentários:** `COMMENT ON TABLE` e `ALTER TABLE ... ALTER COLUMN ... COMMENT` documentam tabela e colunas no Unity Catalog.
* **VACUUM não é executado** — decisão explícita para preservar integralmente o histórico/Time Travel.

## 18. Unity Catalog

* Catálogo `open_water_analytics` com schemas `bronze`, `silver` e `gold`; tabelas Delta **gerenciadas**.
* Volume `/Volumes/open_water_analytics/bronze/landing` para os envelopes JSON brutos.
* Metadados documentados (comentários de tabela/coluna) e governança centralizada no metastore.

## 19. Orquestração com Databricks Workflows

* Job **533699613715352** — `[dev may_nasc37] Open Water Analytics - End-to-End Pipeline`.
* 5 tarefas `notebook_task` sequenciais: `ingestion` → `bronze` → `silver` → `gold` → `delta_governance`; `max_concurrent_runs = 1`.
* Parâmetros da tarefa `ingestion`: `run_date = {{job.start_time.iso_date}}`, `max_locations = 5`, `page_size = 100`.
* Definição como código: `workflows/open_water_analytics_job.yml` incluído por `databricks.yml` (DAB, target `dev`). Instruções de deploy em [`README-DEPLOY.md`](README-DEPLOY.md).
* **Execuções comprovadas:** run `378977879179260` (28/12/2026, SUCCESS na primeira tentativa, ~181 s) e run de finalização `875368939937998` (30/12/2026, SUCCESS, 186,7 s, 5/5 tarefas, após as correções P8/P9) (detalhes na seção 22).
* **Caminhos atualizados (28/12/2026):** após a reorganização dos notebooks em `notebooks/0X_*/`, os caminhos das cinco tarefas foram atualizados em `workflows/open_water_analytics_job.yml` e o bundle reimplantado no dev — o Job `533699613715352` foi atualizado **in place** (deployment version 2), preservando ID, dependências, parâmetros e `max_concurrent_runs=1`.

## 20. Parâmetros e widgets

| Widget | Default interativo | Valor no job | Função |
|---|---|---|---|
| `run_date` | data UTC corrente | `{{job.start_time.iso_date}}` | Partição da Landing e filtros por data |
| `max_locations` | 5 | 5 | Quantidade de estações ST selecionadas |
| `page_size` | 1000 | 100 | Tamanho de página da USGS OGC API |

Os notebooks 02 e 03 recebem `run_date` para localizar o diretório da Landing e filtrar a data de processamento.

## 21. Instruções de configuração e execução

**Pré-requisitos:** conta Databricks (Free Edition), compute serverless, Unity Catalog habilitado.

1. **Setup:** execute `00_environment_setup` (catálogo, schemas e Volume).
2. **Execução manual (interativa):** execute `01_api_ingestion` → `02_bronze_processing` → `03_silver_transformation` → `04_gold_analytics` → `05_delta_governance`, na ordem, ajustando os widgets conforme necessário.
3. **Execução orquestrada (recomendado):** com a CLI autenticada, na raiz do repositório:
   ```bash
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   ````
   Em seguida, dispare o job pela UI (Jobs & Pipelines) ou via CLI (`jobs run-now`).
4. **Verificação:** confira o par de arquivos novos na Landing (`batch_id` do dia), as contagens por `_source_file` na Bronze e as contagens Silver/Gold.

Detalhes de deploy: [`README-DEPLOY.md`](README-DEPLOY.md).

## 22. Resultados obtidos

**Execução de entrega end-to-end — 30/12/2026 (referência principal).**

* **Job ID:** `533699613715352` · **Run ID:** `875368939937998` · **Estado:** SUCCESS · **Duração:** 186,7 s · **5/5 tarefas concluídas**.

| Tarefa | Duração | Estado |
|---|---:|---|
| Ingestion | 87 s | SUCCESS |
| Bronze | 29 s | SUCCESS |
| Silver | 26 s | SUCCESS |
| Gold | 20 s | SUCCESS |
| Delta Governance | 23 s | SUCCESS |

**Estado final das camadas:**

| Camada / tabela | Registros / estado |
|---|---:|
| Landing | 14 arquivos JSON · 7 lotes pareados por `batch_id` |
| `bronze.usgs_monitoring_locations` | 40 |
| `bronze.open_meteo_forecasts` | 40 |
| `silver.dim_monitoring_location` | 5 |
| `silver.fact_weather_forecast` | 360 |
| `gold.dim_location` | 5 |
| `gold.fact_weather_forecast` | 360 |
| `gold.agg_weather_daily` | 15 |

Integridade validada: 360/360 chaves únicas na fato Silver, 24 registros horários por localidade/dia, zero registros órfãos, zero divergências entre Silver e Gold e zero divergências no recálculo do agregado. Governança: Time Travel funcional (versão histórica da fato com 120 linhas), nenhuma operação destrutiva e comentários no Unity Catalog em 7/7 tabelas e 95/95 colunas.

**Correções finais incluídas nesta execução:** P8 (ingestão extrai e valida ambas as APIs antes de persistir os dois envelopes) e P9 (deduplicação determinística na Silver via `row_number`).

**Execução anterior — 28/12/2026.**

* **Job ID:** `533699613715352` · **Run ID:** `378977879179260` · **Estado:** SUCCESS · **Duração:** ~181 s · **Tentativas:** primeira execução, sem erros ou reexecuções.

| Tarefa | Duração | Estado |
|---|---:|---|
| Ingestion | 83 s | SUCCESS |
| Bronze | 26 s | SUCCESS |
| Silver | 20 s | SUCCESS |
| Gold | 16 s | SUCCESS |
| Delta Governance | 22 s | SUCCESS |

**Contagens após a execução:**

| Tabela | Registros |
|---|---:|
| `bronze.usgs_monitoring_locations` | 30 |
| `bronze.open_meteo_forecasts` | 30 |
| `silver.dim_monitoring_location` | 5 |
| `silver.fact_weather_forecast` | 240 |
| `gold.dim_location` | 5 |
| `gold.fact_weather_forecast` | 240 |
| `gold.agg_weather_daily` | 10 |

O crescimento da Silver e da Gold (fato 120 → 240; agregado diário 5 → 10) decorre da **inclusão de um novo dia de previsão meteorológica**: 5 localidades × 24 registros horários por localidade, deduplicados por MERGE na Silver e refletidos no agregado diário (5 localidades × 2 dias). Não se trata de duplicação — a dimensão permanece com 5 registros.

**Registro adicional da execução:**

* Novo par de arquivos Landing gerado para `ingestion_date=2026-12-28`: `monitoring_locations_20261228T144223449444Z.json` e `weather_forecasts_20261228T144223449444Z.json` — **mesmo `batch_id`** nos dois arquivos da execução.
* Todos os arquivos anteriores (lotes de 2026-12-24) **preservados**.
* Duplicatas históricas da Bronze (período anterior à correção P1) **preservadas por decisão** — nenhum registro removido.
* **Nenhum VACUUM executado** (histórico Delta/Time Travel preservado).
* **Workflow e arquitetura mantidos** — nenhuma alteração de definição do job na execução.

**Execução de finalização — 30/12/2026 (após as correções P8/P9).**

* **Job ID:** `533699613715352` · **Run ID:** `875368939937998` · **Estado:** SUCCESS · **Duração:** 186,7 s · 5/5 tarefas: ingestion 87 s · bronze 29 s · silver 26 s · gold 20 s · delta_governance 23 s. Execução de verificação anterior no mesmo dia: run `117857911756924` (SUCCESS, 181 s).
* **Contagens finais:** Bronze 40/40 (7 lotes), Silver 5/360, Gold 5/360/15; Landing 14 arquivos (novo lote pareado `20261230T193323297843Z`). Integridade revalidada: 360/360 chaves únicas, 24 h/localidade/dia exatas, 0 órfãos, agregado reproduzido a partir da fato com 0 divergências; comentários UC 7/7 tabelas e 95/95 colunas.

Relatório completo da entrega: [`docs/RELATORIO_FINAL_FT03.md`](docs/RELATORIO_FINAL_FT03.md).

## 23. Limitações conhecidas

**Limitações conhecidas (executado, com ressalvas):**

* ~~`_extracted_at` retroativo~~ — backfill executado em 29/12/2026 (MERGE UPDATE-only aprovado; 20 linhas, valores idênticos aos envelopes); permanecem NULL apenas os 10 registros legados/tabela por ausência de envelope (limitação documentada no UC).
* As duplicatas históricas da Bronze (10 linhas por tabela, do período pré-correção) foram **deliberadamente preservadas**; a limpeza é etapa futura.
* A política de retenção da Landing (crescimento de 1 par de arquivos por execução) ainda **pode ser formalizada**.
* O horizonte de previsão é o configurado no projeto (`forecast_days=1`, 24 h por execução) — a API não é histórico meteorológico.
* O job permanece com execução **ONE_TIME** (manual), sem agendamento automático.

**Funcionalidades não implementadas (por decisão de escopo):** limpeza das duplicatas históricas; VACUUM/retenção; simulações de falha (testes T8/T9); uso dos módulos `src/` no Workflow.

Nenhuma dessas pendências constitui falha da execução de 28/12/2026.

## 24. Próximas evoluções

* Limpeza opcional das duplicatas históricas da Bronze, preservadas deliberadamente no escopo FT03.
* Formalização de política de retenção/arquivamento da Landing.
* Agendamento do job (schedule) ou trigger sob demanda integrado a eventos.
* Monitoramento e alertas (qualidade/frescor via `_extracted_at`).
* Dashboard BI sobre a Gold; ampliação para medições reais de qualidade da água (USGS measurements), se desejado no futuro.

---

Documentação relacionada: [Relatório Final FT03](docs/RELATORIO_FINAL_FT03.md) · [Status de implementação](docs/IMPLEMENTATION_STATUS.md) · [Auditoria técnica](docs/relatorio_auditoria_tecnica.md) · [Relatório técnico Ingestão/Bronze P1-P2](docs/relatorio_tecnico_ingestao_bronze_p1_p2.md) · [Arquitetura](docs/architecture/architecture.md) · [Dicionário de dados](docs/data_dictionary/data_dictionary.md)

