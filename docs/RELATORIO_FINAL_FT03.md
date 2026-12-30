# Relatório Final — FT03 Engenharia de Dados | Open Water Analytics

**Data original:** 28/12/2026 · **Atualização final:** 30/12/2026 · **Prazo de entrega:** 30/12/2026 · **Estado do projeto:** concluído e validado de ponta a ponta

---

## 1. Resumo executivo

O projeto Open Water Analytics entrega um pipeline de dados completo no Databricks Free Edition: ingestão resiliente de duas APIs públicas (USGS Water Data OGC API e Open-Meteo Forecast API), persistência bruta imutável em Landing (Unity Catalog Volume), arquitetura Medalhão Bronze/Silver/Gold sobre Delta Lake, governança de dados (histórico, Time Travel, OPTIMIZE, comentários) e orquestração de ponta a ponta com Databricks Workflows (5 tarefas sequenciais, definidas como código via Declarative Automation Bundle).

Durante o desenvolvimento, uma auditoria técnica identificou dois problemas críticos — **P1** (Bronze não idempotente, reinsersão a cada reprocesso) e **P2** (sobrescrita de arquivos na Landing) — que foram corrigidos com introdução de `batch_id` único por execução, leitura de diretório, metadados de auditoria e MERGE insert-only. A correção foi testada (T1–T5), validada no Workflow em 28/12/2026 (run `378977879179260`) e novamente executada após os refinamentos de ingestão e Silver em **30/12/2026** (run `875368939937998`, SUCCESS, 186,7 s, 5/5 tarefas). A execução de 30/12 é a referência final desta entrega.

Estado final comprovado em 30/12: Landing com 14 arquivos (7 pares por `batch_id`); Bronze 40/40 registros; Silver dimensão/fato 5/360; Gold dimensão/fato/agregado 5/360/15. Integridade e consistência foram revalidadas, sem operações destrutivas.

## 2. Objetivo

Disponibilizar, de forma automatizada, rastreável e idempotente, previsões meteorológicas horárias para cinco localidades de monitoramento USGS (estações `ST` — streamgages), com modelo analítico dimensional por localidade, hora e dia, pronto para consumo por SQL/BI.

**Limite de interpretação:** o conjunto de dados não contém medições de qualidade da água. USGS fornece cadastro de localidades; Open-Meteo fornece previsão meteorológica. O cruzamento é espacial/temporal, não causal.

## 3. Fontes de dados

| Fonte | Endpoint | Conteúdo | Uso no pipeline |
|---|---|---|---|
| USGS Water Data OGC API | `api.waterdata.usgs.gov/ogcapi/v0/collections/monitoring-locations/items` | Cadastro de localidades de monitoramento (GeoJSON: properties + geometry) | Paginação `rel=next` + fallback `offset`; seleção determinística de 5 estações `ST` com coordenadas distintas |
| Open-Meteo Forecast API | `api.open-meteo.com/v1/forecast` | Previsão meteorológica horária | Uma chamada por localidade: `temperature_2m`, `relative_humidity_2m`, `precipitation`, `wind_speed_10m`; `forecast_days=1`, `timezone=UTC` |

**Justificativa:** APIs públicas, gratuitas e sem chave, com documentação aberta e limites adequados ao volume do projeto; complementaridade cadastro (espacial) + previsão (temporal) que sustenta o modelo analítico.

## 4. Arquitetura

Arquitetura Medalhão orquestrada por Workflow sequencial, com Unity Catalog como camada de governança e Delta Lake como formato de tabela:

```mermaid
flowchart TD
    A["USGS Water Data OGC API"]
    B["Open-Meteo Forecast API"]
    subgraph WF["Databricks Workflow — Job 533699613715352 (ONE_TIME)"]
        T1["ingestion — 01_api_ingestion"]
        T2["bronze — 02_bronze_processing"]
        T3["silver — 03_silver_transformation"]
        T4["gold — 04_gold_analytics"]
        T5["delta_governance — 05_delta_governance"]
        T1 --> T2 --> T3 --> T4 --> T5
    end
    subgraph UC["Unity Catalog — open_water_analytics"]
        V["Volume bronze.landing — JSON por batch_id"]
        BR["Delta — Bronze (2 tabelas)"]
        SV["Delta — Silver (dim + fact)"]
        GD["Delta — Gold (dim + fact + agg)"]
    end
    A --> T1
    B --> T1
    T1 --> V
    V --> T2
    T2 --> BR
    BR --> T3
    T3 --> SV
    SV --> T4
    T4 --> GD
    GD --> T5
    T5 --> GD
    GD --> C["Consumo SQL / BI"]
```

Documentos de arquitetura: [`architecture/architecture.md`](architecture/architecture.md) e [`architecture/adr-002-databricks-medallion.md`](architecture/adr-002-databricks-medallion.md).

## 5. Tecnologias

Python (`requests`) · PySpark · Spark SQL · Delta Lake (MERGE, DESCRIBE HISTORY, Time Travel, OPTIMIZE, comentários) · Databricks Free Edition (compute serverless / Spark Connect) · Unity Catalog (catálogo, schemas, Volume, metadados) · Databricks Workflows (Lakeflow Jobs) · Declarative Automation Bundle (`databricks.yml` + `workflows/open_water_analytics_job.yml`) · Git/GitHub.

## 6. Ingestão

* **Resiliência:** sessão HTTP com `User-Agent`, timeout 30 s, até 4 retentativas com backoff exponencial `min(2^attempt, 30)` + jitter, respeito ao header `Retry-After`, tratamento de 429/5xx, `raise_for_status()` e validação de payload; falha explícita se nenhuma estação válida for encontrada.
* **Paginação:** `rel=next` da OGC API com fallback por `offset`; teto de 5.000 localidades; `page_size=100` no job.
* **Seleção determinística:** apenas `ST` com coordenadas válidas, deduplicação por coordenada (6 casas decimais), ordenação estável e corte em 5 (`max_locations`).
* **Lotes e rastreabilidade:** `batch_id` (timestamp UTC com microssegundos) no nome dos dois arquivos da execução e dentro do envelope `{extracted_at_utc, batch_id, records}`; cadeia execução → arquivo → `_source_file` → registro Bronze.

## 7. Processamento Medalhão

**Landing (Volume).** Envelopes JSON brutos imutáveis por execução, em `/Volumes/open_water_analytics/bronze/landing/{usgs,open_meteo}/ingestion_date=YYYY-MM-DD/`. Arquivos anteriores nunca são sobrescritos (correção P2).

**Bronze (Delta).** Leitura de todos os envelopes do diretório da data; desaninhamento com `explode(records)`; metadados de auditoria `_source_file` (caminho real, de `_metadata.file_path` normalizado), `_ingestion_ts` e `_extracted_at`; validação fail-fast de duplicatas intralote; carga idempotente por **MERGE insert-only** por `(_source_file, monitoring_location_number)` — replay é no-op exato, lote novo entra como ingestão independente e linhas existentes nunca são alteradas (correção P1). Coluna aditiva `_extracted_at` criada por `ALTER TABLE` idempotente (limitação do compute serverless: `autoMerge.enabled` indisponível).

**Silver (Delta).** Tipagem e limpeza (`cast`, `trim`, `upper`), coordenadas validadas, deduplicação determinística por `row_number()` em janelas particionadas pelas chaves de negócio e ordenadas por `_ingestion_ts DESC, _source_file DESC` (refinamento de 30/12); desaninhamento horário do `weather_response.hourly` via `posexplode` + `element_at` por índice (uma linha por localidade × hora UTC); validações fail-fast (chaves nulas, duplicatas `(location_id, forecast_time_utc)`); MERGE upsert por `location_id` (dimensão) e `(location_id, forecast_time_utc)` (fato).

**Gold (Delta).** Reconstrução a cada execução (`overwrite` + `overwriteSchema`): dimensão, fato horária com `forecast_date` e agregado diário.

## 8. Modelagem analítica

| Tabela | Granularidade | Conteúdo |
|---|---|---|
| `gold.dim_location` | localidade | Atributos do cadastro USGS (5) |
| `gold.fact_weather_forecast` | localidade × hora | Temperatura, umidade, precipitação, vento (240) |
| `gold.agg_weather_daily` | localidade × dia | `avg_temperature_c`, `avg_relative_humidity_pct`, `total_precipitation_mm`, `avg_wind_speed_kmh`, `hours_with_precipitation` (10) |

Perguntas analíticas atendidas: temperatura média prevista por localidade/dia; precipitação acumulada por dia; horas com precipitação; comparação de umidade e vento entre localidades. Dicionário completo: [`data_dictionary/data_dictionary.md`](data_dictionary/data_dictionary.md).

## 9. Governança

* **Delta Lake:** `DESCRIBE HISTORY` (histórico de versões), Time Travel (`versionAsOf`), `OPTIMIZE` (compactação) e **sem VACUUM** — histórico preservado por decisão explícita.
* **Unity Catalog:** catálogo `open_water_analytics`, schemas `bronze`/`silver`/`gold`, Volume de Landing, tabelas gerenciadas, comentários de tabela e de coluna registrados nos metadados (`COMMENT ON TABLE`, `ALTER TABLE ... ALTER COLUMN ... COMMENT`).
* **Rastreabilidade:** `batch_id` → arquivo → `_source_file` → registro; `_extracted_at` (extração) distinto de `_ingestion_ts` (carga).

## 10. Orquestração

* Job **533699613715352** (`[dev may_nasc37] Open Water Analytics - End-to-End Pipeline`): 5 tarefas `notebook_task` sequenciais — `ingestion` → `bronze` → `silver` → `gold` → `delta_governance`; `max_concurrent_runs=1`; execução **ONE_TIME** (manual, sem agendamento).
* Parâmetros: `run_date={{job.start_time.iso_date}}`, `max_locations=5`, `page_size=100`.
* Definição como código: DAB (`databricks.yml` + `workflows/open_water_analytics_job.yml`), deploy documentado em `README-DEPLOY.md`.
* **Caminhos corrigidos (28/12/2026):** após a execução, os notebooks foram reorganizados no Workspace sob `notebooks/0X_*/`; os caminhos das cinco tarefas foram atualizados em `workflows/open_water_analytics_job.yml` e o bundle reimplantado no dev — o job foi atualizado **in place** (job_id, dependências, parâmetros e `max_concurrent_runs` preservados). Nenhuma execução foi disparada nesta etapa.

## 11. Testes e evidências

Protocolo de testes da correção P1/P2 (detalhes em [`relatorio_tecnico_ingestao_bronze_p1_p2.md`](relatorio_tecnico_ingestao_bronze_p1_p2.md) e [`relatorio_auditoria_tecnica.md`](relatorio_auditoria_tecnica.md)):

| # | Teste | Resultado |
|---|---|---|
| T1 | Unicidade dos arquivos Landing | Aprovado (3 execuções interativas = 3 pares distintos; arquivos legados preservados) |
| T2 | Idempotência no replay da Bronze | Aprovado (reprocesso = no-op exato) |
| T3 | Nova extração como lote independente | Aprovado (Bronze 10→25→30; 5 lotes por tabela; 0 duplicatas intralote) |
| T4 | Compatibilidade com lotes legados | Aprovado (lote legado não reingerido; `_source_file` idêntico) |
| T5 | Metadados e rastreabilidade | Aprovado (`_ingestion_ts`/`_source_file` sem nulos; batch_id nome = envelope em 3/3) |
| T6 | Efeito a jusante (Silver/Gold) | Aprovado (28/12: fact 120→240, agg 5→10, dim 5 — crescimento incremental esperado) |
| T7 | Workflow de ponta a ponta | Aprovado (run 378977879179260, SUCCESS, 5/5 tarefas) |
| T-PARCIAL | Falha da Open-Meteo após resposta USGS | **Aprovado em 29/12**: extração das duas fontes ocorre antes da persistência; 0 arquivos JSON gravados no lote que falhou |
| T8/T9 | Simulações de falha no processamento Bronze/Silver | **Não executados**; permanecem fora da evidência empírica disponível |

Cronologia comprovada: 24/12 — auditoria inicial, implementação P1/P2 e testes T1–T5; run de auditoria `492891695845760` (SUCCESS, 173 s). 28/12 — execução end-to-end `378977879179260` (SUCCESS, ~181 s). 29/12 — refinamento da ingestão (extração antes da persistência), teste T-PARCIAL e backfill parcial de `_extracted_at`. 30/12 — deduplicação determinística Silver e execuções `117857911756924` (verificação) e `875368939937998` (entrega, SUCCESS, 186,7 s, 5/5 tarefas).

## 12. Resultados

**Execução histórica (28/12/2026) — Job 533699613715352, Run 378977879179260, SUCCESS, ~181 s, primeira tentativa:**

| Tarefa | Duração | Estado |
|---|---:|---|
| Ingestion | 83 s | SUCCESS |
| Bronze | 26 s | SUCCESS |
| Silver | 20 s | SUCCESS |
| Gold | 16 s | SUCCESS |
| Delta Governance | 22 s | SUCCESS |

| Tabela | Registros |
|---|---:|
| `bronze.usgs_monitoring_locations` | 30 |
| `bronze.open_meteo_forecasts` | 30 |
| `silver.dim_monitoring_location` | 5 |
| `silver.fact_weather_forecast` | 240 |
| `gold.dim_location` | 5 |
| `gold.fact_weather_forecast` | 240 |
| `gold.agg_weather_daily` | 10 |

**Explicação do crescimento:** a execução de 28/12 incluiu um **novo dia de previsão meteorológica** — 5 localidades × 24 registros horários por localidade. Na Silver, o MERGE por `(location_id, forecast_time_utc)` adicionou exatamente as horas novas (120 → 240); na Gold, o agregado diário passou a cobrir 5 localidades × 2 dias (5 → 10). A dimensão permanece 5 — não há duplicação.

**Registro adicional:**

* Novo par de arquivos Landing gerado (`ingestion_date=2026-12-28`), com o **mesmo `batch_id`** (`20261228T144223449444Z`) nos dois arquivos da execução.
* Arquivos anteriores preservados (lotes de 2026-12-24 intactos).
* Duplicatas históricas da Bronze preservadas (decisão explícita de não exclusão).
* Nenhum VACUUM executado.
* Workflow e arquitetura mantidos (nenhuma alteração de definição).

## 13. Limitações

**Limitações conhecidas (executado, com ressalvas):**

* Backfill de `_extracted_at`: concluído para os dois primeiros lotes v2 (20 linhas no total, 10 por tabela, valores iguais aos envelopes e 0 divergências). Permanecem NULL apenas os 10 registros legados de cada tabela, pois os envelopes originais não existem mais; essa limitação permanece documentada no Unity Catalog.
* Duplicatas históricas da Bronze (período pré-correção) preservadas por decisão — limpeza é etapa futura.
* Política de retenção/arquivamento da Landing: proposta de preservação integral durante o FT03; formalização definitiva permanece como evolução. Nenhum arquivo foi excluído.
* Horizonte de previsão: `forecast_days=1` (24 h por execução) — Open-Meteo Forecast não é histórico meteorológico.
* Job com execução ONE_TIME (sem agendamento automático).

**Funcionalidades não implementadas (por decisão de escopo, não são falhas):** limpeza das duplicatas históricas na Bronze; VACUUM; testes de falha simulada no processamento Bronze/Silver (T8/T9); uso dos módulos `src/` no Workflow. O backfill de `_extracted_at` foi executado parcialmente conforme descrito acima.

## 14. Conclusão

O Open Water Analytics cumpre integralmente o escopo do FT03: um pipeline de engenharia de dados completo, executado e comprovado de ponta a ponta sobre Databricks, Unity Catalog, Delta Lake e Workflows. As fragilidades críticas identificadas na auditoria (P1/P2) foram corrigidas com mecanismos padrão de mercado — identificação de lotes, carga idempotente transacional e rastreabilidade de ponta a ponta — e validadas por protocolo de testes com evidências registradas. O modelo analítico Gold responde às perguntas de negócio definidas, e as evoluções remanescentes (limpeza histórica opcional, formalização de retenção e eventual agendamento) estão documentadas, sem comprometer a entrega. O pacote final foi publicado na branch `main` do GitHub em 30/12/2026.

## 15. Atualização de finalização — 30/12/2026

Seção que consolida as correções e execuções finais posteriores a 28/12. As seções históricas permanecem para preservar a cronologia; esta seção representa o estado final da entrega.

**Correções de robustez aplicadas e comprovadas (29–30/12):**

* **P8 (29/12, v3 da ingestão):** extrair e validar AMBAS as APIs antes de gravar os envelopes — falha em uma fonte não deixa lote parcial na Landing (testes controlados T1–T6/T-PARCIAL; 0 arquivos JSON no lote falho).
* **P9 (30/12, v2 do notebook 03):** deduplicação Silver determinística por `row_number` (ordem `_ingestion_ts DESC, _source_file DESC`) em substituição ao `dropDuplicates` — prevalece o snapshot mais recente por chave; idempotência estrita comprovada por EXCEPT bidirecional 0/0 entre versões consecutivas (TS1/TS2).
* **Backfill `_extracted_at` (29/12, aprovado):** MERGE UPDATE-only, 20 linhas (10/tabela) nos 2 primeiros lotes v2, valores idênticos aos envelopes (0 divergências); 10 legados/tabela permanecem NULL (sem envelope — limitação documentada no UC).

**Execuções finais (Job `533699613715352`, após P8/P9):**

| Run | Data/hora (UTC) | Duração | Estado |
|---|---|---:|---|
| `117857911756924` | 30/12 ~18:30 | 181 s | SUCCESS, 5/5 tarefas (verificação pós-P9) |
| `875368939937998` | 30/12 19:32 | 186,7 s | SUCCESS, 5/5 tarefas — **execução de entrega** (ingestion 87 s · bronze 29 s · silver 26 s · gold 20 s · governance 23 s) |

**Estado final comprovado (pós-run `875368939937998`, validado por consultas):**

| Camada | Estado | Evidência |
|---|---|---|
| Landing | 14 JSON, 7 lotes pareados por `batch_id` (novo lote `20261230T193323297843Z`) | listagem do Volume |
| Bronze | 40/40 linhas, 7 lotes, MERGE ins=5/tabela (usgs v60, meteo v21), 0 nulos de metadados, 0 lotes sem par | SQL + DESCRIBE HISTORY |
| Silver | dim 5, fact 360/360 chaves únicas; 24h exatas por localidade/dia (24, 28 e 30/12 × 120); 0 órfãos; origem do dia 30/12 determinística (lote mais recente) | SQL |
| Gold | dim 5, fact 360, agg 15/15; consistência Silver→Gold 0/0 divergências; **recálculo do agregado = 0 divergências** | SQL |
| Governança | Time Travel funcional (fact v0 = 120 linhas); 0 operações destrutivas nas 7 tabelas; comentários UC 7/7 tabelas e 95/95 colunas | DESCRIBE HISTORY + information_schema |

**Perguntas de negócio (valores finais observados):** temperatura média 3,19–5,43 °C por localidade/dia; precipitação acumulada 0,0 mm; 0 h com precipitação; umidade 51,8–73,8% e vento 4,2–18,0 km/h entre localidades.

**Ressalva de governança:** o OPTIMIZE é executado pelo notebook 05, porém em tabelas de arquivo único a compactação é um no-op (sem commit OPTIMIZE no histórico Delta) — registrado com honestidade; VACUUM permanece não executado.

**Publicação concluída:** notebooks 01 v3 e 03 v2 com deduplicação determinística, `src/extraction/pipeline.py` v3 e documentação final publicados na branch `main` em 30/12/2026. Commit de artefatos: `5b72d2361b76d792c308a8df63f733e1af3b26d7`; atualização posterior do status: `99af0c69326c42d5bc93085c10965239f860a969`; atualização do README: `cee51a18fc507799df0a2c1e392149d3eb5c632d`.

---

Documentação relacionada: [`../README.md`](../README.md) · [`IMPLEMENTATION_STATUS.md`](IMPLEMENTATION_STATUS.md) · [`relatorio_auditoria_tecnica.md`](relatorio_auditoria_tecnica.md) · [`relatorio_tecnico_ingestao_bronze_p1_p2.md`](relatorio_tecnico_ingestao_bronze_p1_p2.md) · [`correcoes_p1_p2/`](correcoes_p1_p2) · [`architecture/`](architecture) · [`data_dictionary/`](data_dictionary)
