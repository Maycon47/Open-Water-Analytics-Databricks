# Relatório de Auditoria Técnica End-to-End — Open Water Analytics

**Data da auditoria:** 2026-12-24  
**Workspace:** Databricks Free Edition (dbc-0f39614d-b4bd)  
**Catálogo:** `open_water_analytics`  
**Job auditado:** `[dev may_nasc37] Open Water Analytics - End-to-End Pipeline` (ID `533699613715352`)  
**Run auditado:** `492891695845760`  
**Metodologia:** auditoria apenas-leitura — leitura de notebooks, metadados Unity Catalog, histórico Delta, APIs REST de Jobs e consultas SQL/PySpark de validação. Nenhuma alteração, reingestão, reexecução de workflow ou operação destrutiva (VACUUM, DROP, DELETE) foi executada.

---

## 1. Resumo Executivo

O pipeline Open Water Analytics está **implantado e funcional**: o job com cinco tarefas encadeadas (ingestion → bronze → silver → gold → delta_governance) executou com sucesso em 173s (~2m53s), produziu os dois arquivos JSON de landing, as duas tabelas Bronze, duas tabelas Silver (5 e 120 registros), três tabelas Gold (5, 120 e 5 registros) e aplicou governança Delta (histórico, comentários, OPTIMIZE).

A auditoria **confirmou** os pilares centrais de um pipeline nível Pleno: arquitetura Medalhão organizada em catálogo dedicado, rastreabilidade via `_ingestion_ts`/`_source_file`, desaninhamento correto das previsões horárias, deduplicação e idempotência comprovadas empiricamente na Silver (MERGE), integridade referencial entre dimensão e fato em todas as camadas, agregações Gold coerentes (reprocessadas = armazenadas, zero divergências) e capacidade de Time Travel verificada por leitura de versão anterior.

Os principais achados negativos são: **(1)** a camada Bronze **não é idempotente** (append) — hoje com 10 registros para 5 entidades, provenientes de duas execuções (manual + job); **(2)** o arquivo de landing é **sobrescrito** em reingestões do mesmo dia, perdendo o envelope anterior; **(3)** comentários de tabela/coluna existem **apenas** em `gold.agg_weather_daily` (as demais 6 tabelas não têm comentários); **(4)** o OPTIMIZE executou sem erro, mas **não há commit `OPTIMIZE` no histórico Delta** (tabela com 1 arquivo de ~2,7 KB — compactação sem efeito); **(5)** o job não tem agendamento (trigger ONE_TIME) nem notificações de falha.

**Conclusão:** nível de maturidade **Pleno parcialmente comprovado** (~79% dos requisitos auditados plenamente confirmados; nenhum requisito NÃO ATENDIDO). As pendências são corrigíveis sem retrabalho estrutural.

---

## 2. Arquitetura Identificada

```
USGS OGC API (monitoring-locations)     Open-Meteo Forecast API (hourly)
            │                                      │
            ▼                                      ▼
  /Volumes/open_water_analytics/bronze/landing
      usgs/ingestion_date=YYYY-MM-DD/monitoring_locations.json
      open_meteo/ingestion_date=YYYY-MM-DD/weather_forecasts.json
            │                                      │
            ▼  (explode records + metadados _ingestion_ts/_source_file)
  bronze.usgs_monitoring_locations      bronze.open_meteo_forecasts
            │                                      │
            ▼  (padronização, tipagem, filtros, dedup)   ▼ (posexplode hourly)
  silver.dim_monitoring_location ◄────── silver.fact_weather_forecast
            │                                      │
            ▼                (join inner + agregações)
  gold.dim_location ──► gold.fact_weather_forecast ──► gold.agg_weather_daily
                                │
                                ▼
                 05_delta_governance (histórico, time travel, OPTIMIZE, comentários)
```

**Orquestração:** Job multi-tarefa linear com `run_if: ALL_SUCCESS`, `max_concurrent_runs: 1`, fila habilitada, implantado via Declarative Automation Bundle (metadados em `.bundle/open-water-analytics/dev/state/metadata.json`), tag `dev: may_nasc37`.

**Notebooks (workspace `Open-Water-Analytics/Open-Water-Analytics-Workspace-Import`):** `00_environment_setup`, `01_api_ingestion`, `02_bronze_processing`, `03_silver_transformation`, `04_gold_analytics`, `05_delta_governance`.

**Parâmetros do job:** ingestion recebe `max_locations=5`, `page_size=100`, `run_date={{job.start_time.iso_date}}`; bronze recebe `run_date` dinâmico.

---

## 3. Matriz de Conformidade dos Requisitos

Legenda: ✅ CONFIRMADO · 🟡 PARCIALMENTE CONFIRMADO · ⏳ PENDENTE · ❌ NÃO ATENDIDO

### A. Ingestão
| # | Requisito | Status | Evidência resumida |
|---|---|---|---|
| A1 | Integridade dos arquivos JSON | ✅ | 2 arquivos parseados com `multiLine`; envelopes com `extracted_at_utc` = 2026-12-24T20:54:05Z e `records` = 5 e 5 |
| A2 | Paginação e tratamento de falhas | ✅ | Código: paginação via `rel=next` + fallback por `offset`; 4 retentativas, backoff exponencial, respeito a `Retry-After`, timeout 30s, validação de payload; execução sem erros. *Ressalva: só o caminho feliz foi exercitado* |
| A3 | Parametrização (widgets) | ✅ | Widgets `run_date`, `max_locations`, `page_size` definidos e consumidos; job repassa `max_locations=5`, `page_size=100`, `run_date` dinâmico |
| A4 | Quantidade de registros | ✅ | 5 localidades USGS + 5 meteorológicas; 24 valores horários por localidade (janela 2026-12-24 00:00–23:00 UTC) |
| A5 | Consistência arquivos × tabelas Bronze | 🟡 | Arquivo tem 5 registros; Bronze tem 10 linhas (mesmas 5 entidades, `_source_file` idêntico) — duplicidade por reexecução em modo append |

### B. Bronze
| # | Requisito | Status | Evidência resumida |
|---|---|---|---|
| B1 | Existência das tabelas Delta | ✅ | `bronze.usgs_monitoring_locations` e `bronze.open_meteo_forecasts`, MANAGED, Delta |
| B2 | Tipos de dados | ✅ | `latitude`/`longitude` DOUBLE, `_ingestion_ts` TIMESTAMP, `_source_file` STRING; demais atributos crus em STRING (esperado na Bronze) |
| B3 | Metadados `_ingestion_ts` e `_source_file` | ✅ | Presentes nas duas tabelas; 0 nulos; dois lotes visíveis (horas 19h e 20h UTC) |
| B4 | Integridade e rastreabilidade | 🟡 | Rastreável ao arquivo de origem; porém sem dedup/idempotência (10 linhas para 5 chaves) e envelope de mesmo dia sobrescrito no landing |

### C. Silver
| # | Requisito | Status | Evidência resumida |
|---|---|---|---|
| C1 | Padronização snake_case | ✅ | Todas as colunas de negócio em snake_case; colunas técnicas com prefixo `_` (`_ingestion_ts`, `_source_file`) — convenção aceitável |
| C2 | Tipagem e tratamento de nulos | ✅ | Casts para string/double/timestamp; 0 nulos verificados em todas as colunas da dim e da fact |
| C3 | Desaninhamento | ✅ | `posexplode` do array `hourly.time` + `element_at` por índice; 10 linhas bronze × 24 h → 120 linhas únicas |
| C4 | Deduplicação | ✅ | `dropDuplicates` por chave; 0 duplicatas por `location_id` e por (`location_id`, `forecast_time_utc`) |
| C5 | MERGE e idempotência | ✅ | Histórico Delta registra `MERGE` (v1) após `CREATE OR REPLACE` (v0); duas cargas na Bronze → Silver estável em 5/120 |
| C6 | Integridade referencial | ✅ | 0 órfãos da fact para a dim; faixa de coordenadas validada (-90..90 / -180..180); gate de qualidade no notebook levanta erro em violação |

### D. Gold
| # | Requisito | Status | Evidência resumida |
|---|---|---|---|
| D1 | Modelo dimensional | ✅ | Estrela: `gold.dim_location` (5) → `gold.fact_weather_forecast` (120) + `gold.agg_weather_daily` (5) |
| D2 | Relacionamentos dim × fato | ✅ | 0 órfãos fact → dim (inner join na construção preserva integridade) |
| D3 | Agregações | ✅ | Recálculo a partir da fact reproduz exatamente a agg (0 divergências após arredondamento 4 casas) |
| D4 | Coerência dos indicadores | ✅ | Unidades explícitas (`_c`, `_pct`, `_mm`, `_kmh`); `hours_with_precipitation` = 0 coerente com precipitação 0.0 em todas as horas |
| D5 | ≥ 4 perguntas de negócio | ✅ | (1) temperatura média por localidade/dia; (2) precipitação acumulada; (3) horas com precipitação; (4) comparação de umidade/vento — todas respondidas pela agg. *Ressalva: janela de 24h limita análises multi-diária* |

### E. Delta Lake e Unity Catalog
| # | Requisito | Status | Evidência resumida |
|---|---|---|---|
| E1 | Histórico Delta | ✅ | Todas as 7 tabelas com histórico versionado (Bronze 2 versões; Silver 2; Gold dim/fact 2; agg 18 versões) |
| E2 | Time Travel | ✅ | Leitura `versionAsOf=0` bem-sucedida na auditoria (agg: 5 linhas; silver fact: 120). *Nota: na 1ª execução manual o notebook imprimiu "ainda não existe versão anterior"* |
| E3 | OPTIMIZE | 🟡 | Implementado e executado sem erro (tarefa SUCCESS), mas **nenhuma operação `OPTIMIZE` no histórico** — tabela com 1 arquivo (~2,7 KB), compactação sem efeito |
| E4 | Retenção e VACUUM | 🟡 | VACUUM deliberadamente não executado (decisão documentada no notebook para preservar Time Travel; 0 operações VACUUM nos históricos); nenhuma propriedade de retenção customizada configurada (padrão Delta) — política de retenção a definir conforme o volume cresce |
| E5 | Comentários de tabela/colunas | 🟡 | `gold.agg_weather_daily` completa (comentário de tabela + 7 colunas); as outras 6 tabelas (Bronze, Silver, `gold.dim_location`, `gold.fact_weather_forecast`) **sem comentários** |
| E6 | Governança e organização | ✅ | Catálogo dedicado, schemas bronze/silver/gold, tabelas MANAGED, Volume landing no schema bronze, implantação via bundle (DAB), tags de ambiente |

### F. Workflow
| # | Requisito | Status | Evidência resumida |
|---|---|---|---|
| F1 | Cinco tarefas | ✅ | ingestion, bronze, silver, gold, delta_governance |
| F2 | Dependências e sequência | ✅ | Cadeia linear ingestion→bronze→silver→gold→delta_governance, todas `run_if: ALL_SUCCESS` |
| F3 | Parâmetros efetivamente utilizados | ✅ | `max_locations=5`, `page_size=100`, `run_date={{job.start_time.iso_date}}` (ingestion e bronze) |
| F4 | Execução bem-sucedida | ✅ | Run `492891695845760` SUCCESS; início 20:52:55 UTC, fim 20:55:49 UTC (173s ≈ 2m53s); 5/5 tarefas SUCCESS (ingestion 80s, bronze 16s, silver 22s, gold 15s, governance 20s) |
| F5 | Logs e métricas | 🟡 | Durações e estados por tarefa disponíveis na UI/API; `notebook_output` do run vazio (saída de células não retida no job) |
| F6 | Reexecução segura | 🟡 | Silver (MERGE) e Gold (overwrite) são idempotentes — comprovado; Bronze **acumula duplicatas** e landing é **sobrescrito** no mesmo dia |

**Totais:** 26 CONFIRMADO · 7 PARCIALMENTE CONFIRMADO · 0 PENDENTE · 0 NÃO ATENDIDO (33 requisitos auditados).

---

## 4. Evidências Coletadas

### 4.1 Workflow e execução
- Job `533699613715352`: definição com 5 tarefas e dependências lineares; `max_concurrent_runs=1`; fila habilitada; trigger ONE_TIME (sem cron); sem notificações e-mail/webhook; timeout 0 (ilimitado); implantado via bundle (deployment_id `3655946122939893`, version_id `1`).
- Run `492891695845760`: `result_state=SUCCESS`; `run_duration=173489ms`; todas as 5 tarefas SUCCESS; única execução registrada do job (runs/list: count=1).
- Durações por tarefa (execução): ingestion 80s · bronze 16s · silver 22s · gold 15s · delta_governance 20s.

### 4.2 Linha do tempo identificada (importante)
Os notebooks foram executados **manualmente** primeiro (células: setup 19:08 UTC → ingestion 19:11 → bronze 19:12 → silver 19:14 → gold 19:15–19:16 → governance 19:19, com complemento de comentários às 19:29) e **depois** o job executou o pipeline completo (20:52:55–20:55:49 UTC). Consequências diretas: Bronze criada às 19:12 (CREATE) e acrescida às 20:54 (WRITE) → **10 linhas**; arquivos de landing sobrescritos às 20:54 (envelope atual = do job); Silver fez CREATE (19:14) e MERGE (20:55) → manteve 5/120; Gold sobrescrito às 20:55; comentários reaplicados pelo job (versões 10–17 do histórico da agg).

### 4.3 Landing (Volume)
- `.../landing/usgs/ingestion_date=2026-12-24/monitoring_locations.json` — JSON válido; `extracted_at_utc=2026-12-24T20:54:05Z`; 5 registros.
- `.../landing/open_meteo/ingestion_date=2026-12-24/weather_forecasts.json` — JSON válido; mesmo envelope de extração; 5 registros (cada um com resposta horária aninhada de 24 posições).
- Ingestão: seleção determinística de estações `ST` com coordenadas distintas (arredondadas a 6 casas), ordenação estável por `monitoring_location_number`, limite `max_locations=5`; erro explícito se nenhuma estação válida.

### 4.4 Bronze
| Tabela | Linhas | Chaves distintas | Nulos em `_ingestion_ts`/`_source_file` | Lotes (`_ingestion_ts`) |
|---|---|---|---|---|
| bronze.usgs_monitoring_locations | 10 | 5 | 0 | 19h UTC e 20h UTC |
| bronze.open_meteo_forecasts | 10 | 5 | 0 | 19h UTC e 20h UTC |

- Histórico: v0 `CREATE TABLE AS SELECT` (19:12), v1 `WRITE` (20:54) em ambas — confirma o append duplicado.
- `_source_file` idêntico nos dois lotes (mesmo caminho por `run_date`).

### 4.5 Silver
- `dim_monitoring_location`: 5 linhas; 0 duplicatas por `location_id`; 0 nulos em todas as 8 colunas; coordenadas dentro da faixa válida.
- `fact_weather_forecast`: 120 linhas; 0 duplicatas por (`location_id`, `forecast_time_utc`); 0 nulos nas 6 colunas de negócio verificadas; 0 órfãos vs. dim; janela 2026-12-24 00:00 → 23:00 UTC.
- Histórico: v0 `CREATE OR REPLACE TABLE AS SELECT` (19:14), v1 `MERGE` (20:55) — idempotência comprovada empiricamente (10 linhas na Bronze → 5/120 na Silver).
- Notebook contém gate de qualidade que levanta `ValueError` em chave nula, coordenada inválida ou duplicidade.

### 4.6 Gold
- `dim_location`: 5 linhas. `fact_weather_forecast`: 120 linhas (inclui `forecast_date` e colunas de auditoria). `agg_weather_daily`: 5 linhas, 5 chaves distintas, 1 data (2026-12-24).
- Integridade: 0 órfãos fact → dim.
- Coerência: agg recalculada a partir da fact = agg armazenada (comparação por `subtract` bidirecional → 0 divergências).
- `hours_with_precipitation` = 0 em todas as linhas, coerente com `precipitation_mm` = 0.0 em todas as horas.

### 4.7 Governança Delta / Unity Catalog
- Histórico: Bronze 2 versões; Silver 2; `gold.dim_location` 2; `gold.fact_weather_forecast` 2; `gold.agg_weather_daily` 18 (CTAS ×3, SET TBLPROPERTIES ×2 = comentário de tabela, CHANGE COLUMN ×14 = comentários de colunas, incluindo as duas rodadas manual+job).
- Time Travel: `spark.read.option("versionAsOf", 0)` executado na auditoria com sucesso (agg: 5 linhas; silver fact: 120 linhas).
- OPTIMIZE: nenhuma operação `OPTIMIZE` em nenhum histórico; `DESCRIBE DETAIL` da agg: `numFiles=1`, `sizeInBytes=2733`.
- VACUUM: 0 operações em todos os históricos (decisão documentada); nenhuma propriedade de retenção customizada (chaves de tabela: apenas features Delta padrão).
- Comentários: `gold.agg_weather_daily` — comentário de tabela ("Agregado diário de previsão meteorológica por localidade de monitoramento USGS.") + comentários nas 7 colunas, todos confirmados via `information_schema.columns`. Demais 6 tabelas: `comment` nulo.
- Organização: catálogo `open_water_analytics` com schemas bronze/silver/gold/default/information_schema; 7 tabelas MANAGED; volume `landing` no schema bronze.

---

## 5. Problemas e Riscos Encontrados

| # | Severidade | Problema | Causa provável | Impacto |
|---|---|---|---|---|
| P1 | Alta | Bronze não idempotente: 10 linhas para 5 entidades | `mode("append")` no notebook 02, somado à execução manual prévia ao job | Crescimento descontrolado em reexecuções; contagens de Bronze deixam de refletir a realidade; custo de armazenamento |
| P2 | Média | Envelope de landing sobrescrito no mesmo dia | `dbutils.fs.put(..., True)` + partição apenas por data | Perda do raw anterior em reingestões intradiárias; rastreabilidade de execuções reduzida |
| P3 | Média | Comentários apenas em `gold.agg_weather_daily` | Governança concentrada em uma tabela | Metadados incompletos para consumidores das outras 6 tabelas |
| P4 | Média | OPTIMIZE sem commit no histórico | Tabela minúscula (1 arquivo) — compactação é no-op | Evidência frágil para o requisito de otimização em avaliação |
| P5 | Média | Job sem agendamento e sem notificações | Trigger ONE_TIME; notificações vazias | Dependência de disparo manual; falhas não comunicadas |
| P6 | Baixa | Saída das células não retida no run do job (`notebook_output` vazio) | Padrão de jobs em notebook | Evidências de execução dependem da UI das tarefas |
| P7 | Baixa | Janela de previsão de 24h (forecast_days=1) | Escopo da fonte | Perguntas de negócio multi-diária não respondíveis hoje |
| P8 | Baixa | Default de widget `page_size` diverge do job (1000 vs. 100) | Parâmetro não sincronizado | Confusão ao executar o notebook fora do job |
| P9 | Baixa | Bronze tipos crus (altitude, datas como STRING) | Esperado na camada Bronze | Nenhum — tratado na Silver |
| P10 | Baixa | Dimensão sem versionamento (SCD) | `whenMatchedUpdateAll` atualiza in-place | Histórico de mudanças de localidade indisponível (aceitável no escopo) |

---

## 6. Correções Necessárias, Priorizadas

> Nenhuma correção foi aplicada nesta auditoria (regra 5 da missão). Recomendações:

1. **P1 — Idempotência na Bronze:** trocar o append por MERGE por chave natural (`monitoring_location_number`) ou por `replaceWhere`/overwrite por partição `run_date`; alternativa pragmática: filtrar por `_source_file` do dia no processamento Silver (já ocorre implicitamente via dedup, mas a Bronze continua crescendo).
2. **P2 — Preservar envelopes de landing:** incluir timestamp de execução no nome do arquivo (ex.: `monitoring_locations_20261224T2054Z.json`) ou particionar por `ingestion_datetime`.
3. **P3 — Estender comentários:** replicar `COMMENT ON TABLE` e `ALTER COLUMN ... COMMENT` para as 6 tabelas restantes (Bronze, Silver e Gold dim/fact).
4. **P4 — Evidência de OPTIMIZE:** registrar no FT03 o resultado do `DESCRIBE DETAIL` (numFiles/sizeInBytes) antes/depois; OPTIMIZE só produz commit quando há arquivos a compactar.
5. **P5 — Operacionalização:** definir cron (ex.: diário) e notificações por e-mail/webhook de falha, se o FT03 exigir automação contínua.
6. **P6 — Evidências de run:** adicionar `print` de contagens-chave por tarefa (ficam no log do run) ou usar saída estruturada de job.
7. **P7 — Amplitude de negócio:** elevar `forecast_days` (ex.: 7) para viabilizar análises multi-diária, se desejado.
8. **P8 — Sincronizar `page_size`** default do widget com o valor do job.

---

## 7. Consultas SQL Utilizadas na Validação

As validações foram executadas em PySpark; abaixo, as consultas equivalentes:

```sql
-- Contagens por camada
SELECT 'bronze.usgs' t, COUNT(*) FROM open_water_analytics.bronze.usgs_monitoring_locations
UNION ALL SELECT 'bronze.open_meteo', COUNT(*) FROM open_water_analytics.bronze.open_meteo_forecasts
UNION ALL SELECT 'silver.dim', COUNT(*) FROM open_water_analytics.silver.dim_monitoring_location
UNION ALL SELECT 'silver.fact', COUNT(*) FROM open_water_analytics.silver.fact_weather_forecast
UNION ALL SELECT 'gold.dim', COUNT(*) FROM open_water_analytics.gold.dim_location
UNION ALL SELECT 'gold.fact', COUNT(*) FROM open_water_analytics.gold.fact_weather_forecast
UNION ALL SELECT 'gold.agg', COUNT(*) FROM open_water_analytics.gold.agg_weather_daily;

-- Duplicatas por chave natural
SELECT location_id, COUNT(*) FROM open_water_analytics.silver.dim_monitoring_location GROUP BY 1 HAVING COUNT(*) > 1;
SELECT location_id, forecast_time_utc, COUNT(*) FROM open_water_analytics.silver.fact_weather_forecast GROUP BY 1,2 HAVING COUNT(*) > 1;

-- Integridade referencial (órfãos)
SELECT COUNT(*) FROM open_water_analytics.silver.fact_weather_forecast f
LEFT JOIN open_water_analytics.silver.dim_monitoring_location d ON f.location_id = d.location_id
WHERE d.location_id IS NULL;

-- Coerência da agregação Gold (fact → agg)
SELECT location_id, forecast_date, ROUND(AVG(temperature_2m),4) avg_t, ROUND(SUM(precipitation_mm),4) tot_p,
       SUM(CASE WHEN precipitation_mm > 0 THEN 1 ELSE 0 END) hours_p
FROM open_water_analytics.gold.fact_weather_forecast GROUP BY 1,2;

-- Histórico Delta e operações
DESCRIBE HISTORY open_water_analytics.gold.agg_weather_daily;

-- Time Travel (versão anterior)
SELECT * FROM open_water_analytics.gold.agg_weather_daily VERSION AS OF 0;

-- Detalhes físicos (evidência de OPTIMIZE)
DESCRIBE DETAIL open_water_analytics.gold.agg_weather_daily;

-- Comentários de tabelas e colunas
SELECT table_schema, table_name, comment FROM open_water_analytics.information_schema.tables
WHERE table_schema IN ('bronze','silver','gold');
SELECT table_name, column_name, data_type, comment FROM open_water_analytics.information_schema.columns
WHERE table_schema = 'gold' ORDER BY table_name, ordinal_position;

-- Nulos em metadados de auditoria
SELECT COUNT(*) FROM open_water_analytics.bronze.usgs_monitoring_locations
WHERE _ingestion_ts IS NULL OR _source_file IS NULL;
```

APIs utilizadas: `GET /api/2.1/jobs/get`, `GET /api/2.1/jobs/runs/get`, `GET /api/2.1/jobs/runs/get-output`, `GET /api/2.1/jobs/runs/list`.

---

## 8. Avaliação Final do Nível de Maturidade

| Dimensão | Nota | Justificativa |
|---|---|---|
| A. Ingestão | 4/5 | Resiliente e parametrizada; consistência Bronze×arquivo comprometida pelo append |
| B. Bronze | 3/4 | Rastreável e com metadados; não idempotente |
| C. Silver | 7/7 | Todos os requisitos confirmados com evidência empírica |
| D. Gold | 5/5 | Modelo coerente, agregações exatas, 4 perguntas respondíveis |
| E. Delta/UC | 3/6 | Histórico e Time Travel sólidos; OPTIMIZE/VACUUM/comentários parcialmente cobertos |
| F. Workflow | 4/6 | Encadeamento e execução impecáveis; evidências de log e reexecução parcialmente seguros |

**Classificação global:** **Pleno — parcialmente comprovado (≈79%)**. Nenhum requisito está NÃO ATENDIDO e não há falha estrutural de arquitetura; os gaps são operacionais (idempotência da Bronze, cobertura de metadados, evidência de OPTIMIZE, automação do job). O pipeline atende ao núcleo nível Pleno e, com as correções P1–P3 aplicadas, atinge plenamente o nível.

---

## 9. Checklist de Conclusão para Entrega do FT03

| Item | Status |
|---|---|
| Catálogo/schemas/volume criados e organizados | ✅ Concluído |
| Ingestão resiliente de 2 fontes com widgets | ✅ Concluído |
| Arquivos JSON íntegros no landing (particionados por data) | ✅ Concluído |
| Tabelas Bronze Delta com metadados de auditoria | ✅ Concluído |
| Bronze idempotente | ⏳ Pendente (P1) |
| Silver padronizada, tipada, deduplicada, MERGE idempotente | ✅ Concluído |
| Integridade referencial Silver/Gold | ✅ Concluído |
| Gold dimensional com agregações coerentes | ✅ Concluído |
| 4 perguntas de negócio respondíveis | ✅ Concluído |
| Histórico Delta + Time Travel demonstrável | ✅ Concluído |
| OPTIMIZE com evidência de efeito | ⏳ Pendente (P4 — sem commit no histórico; registrar numFiles/sizeInBytes) |
| Política de retenção/VACUUM documentada | ⏳ Pendente (decisão registrada; política formal ausente) |
| Comentários em todas as tabelas Gold | ⏳ Pendente (apenas agg_weather_daily) |
| Job com 5 tarefas encadeadas executado com sucesso | ✅ Concluído |
| Reexecução end-to-end segura | ⏳ Pendente (Bronze duplica; landing sobrescreve) |
| Agendamento/notificações do job | ⏳ Pendente (se exigido pelo FT03) |
| Relatório de auditoria salvo em `docs/` | ✅ Concluído (este documento) |

---

## 10. Pendências Objetivas (impedem considerar o projeto 100% concluído)

1. **Idempotência da Bronze** — eliminar o append duplicado (10 linhas / 5 entidades) antes de novas reexecuções.
2. **Sobrescrita do envelope de landing no mesmo dia** — preservar histórico de extrações raw.
3. **Comentários de tabela/coluna** — aplicar nas 6 tabelas restantes (bronze ×2, silver ×2, gold dim/fact).
4. **Evidência de OPTIMIZE** — registrar `numFiles`/`sizeInBytes` antes/depois (hoje sem commit no histórico por tabela de arquivo único).
5. **Política formal de retenção/VACUUM** — documentar janela de Time Travel pretendida.
6. **Automação operacional do job** — agendamento e notificação de falha, se requisito do FT03.
7. **Reexecução end-to-end verificada** — executar uma segunda rodada do job após a correção P1 e evidenciar contagens estáveis (5/120/5 e Bronze sem crescimento).

---

*Relatório gerado por auditoria técnica automatizada (apenas leitura) em 2026-12-24. Todas as afirmações desta seção 1–10 são lastreadas nas evidências das seções 3 e 4.*
---

## 11. Acompanhamento das correções — posição em 30/12/2026

Esta seção é um adendo à auditoria de 24/12/2026. As seções 1–10 permanecem **fotografia histórica do ambiente auditado naquela data** e não devem ser lidas como descrição do estado atual. Os achados originais não foram apagados nem reescritos; abaixo está a reavaliação com base nas implementações e evidências posteriores documentadas no Relatório Final FT03 e no relatório técnico P1/P2.

### 11.1 Matriz de situação dos achados originais

| Achado original | Situação em 30/12/2026 | Evidência / ressalva |
|---|---|---|
| P1 — Bronze não idempotente | **Resolvido** | MERGE insert-only por arquivo e chave natural; replay do lote já ingerido comprovado como no-op. Estado final: 40 registros por tabela e 7 lotes rastreáveis. |
| P2 — sobrescrita dos envelopes Landing | **Resolvido** | Arquivos identificados por batch_id, pareados entre USGS e Open-Meteo; 14 arquivos em 7 pares no estado final. |
| P3 — comentários incompletos no Unity Catalog | **Resolvido** | Comentários verificados em 7/7 tabelas e 95/95 colunas via metadados do Unity Catalog. |
| P4 — OPTIMIZE sem commit de compactação | **Limitação conhecida; sem evidência de ganho de compactação** | O comando foi executado, mas no cenário de tabela de arquivo único foi no-op e não gerou commit OPTIMIZE no histórico. Não declarar melhoria de desempenho. VACUUM não foi executado. |
| P5 — Job ONE_TIME, sem schedule/notificações | **Permanece como evolução operacional** | O Job continua manual (ONE_TIME); agendamento e notificações não foram implementados. |
| P6 — saída estruturada das tarefas não retida no run | **Sem nova evidência de alteração** | Este ponto não foi reavaliado por uma alteração específica; não presumir resolvido. |
| P7 — horizonte forecast_days=1 | **Decisão mantida no escopo atual** | 24 horas por execução foram consideradas suficientes para as perguntas de negócio entregues. Ampliar para 3–7 dias permanece opcional e não foi implementado. |
| P8 — divergência page_size default interativo × Job | **Não declarado resolvido** | A referência histórica registra 1000 no default interativo e 100 no Job. Este adendo não apresenta evidência de sincronização desses valores. |
| P9 — tipos crus na Bronze | **Comportamento intencional da arquitetura Medalhão** | A Bronze preserva tipos de origem; casts, padronização e validação são aplicados na Silver. Não é uma correção pendente por si só. |
| P10 — dimensão sem SCD | **Fora do escopo implementado** | A dimensão atualiza valores por chave; histórico de mudanças de atributos da localidade não foi implementado. Tratar como evolução caso exista requisito analítico de histórico dimensional. |

### 11.2 Refinamentos posteriores que não devem ser confundidos com os P8/P9 originais

Durante o refinamento de 29–30/12 foram usados novamente os rótulos P8 e P9 para dois riscos diferentes dos itens P8 e P9 da tabela da auditoria original:

- **P8 do refinamento — persistência parcial na ingestão:** resolvido no notebook 01 v3 e em src/extraction/pipeline.py v3. As duas APIs são extraídas e validadas antes de qualquer gravação; se uma fonte falhar, nenhum envelope do lote incompleto é persistido. O teste controlado T-PARCIAL foi aprovado com zero arquivos gravados no lote falho.
- **P9 do refinamento — deduplicação Silver não determinística:** resolvido no notebook 03 por row_number() particionado pelas chaves de negócio e ordenado por _ingestion_ts DESC, _source_file DESC. A validação EXCEPT bidirecional apresentou zero divergências.

Os rótulos são identificadores locais dos refinamentos e **não renumeram nem substituem** os achados P8 e P9 da auditoria original. Para referência futura, utilizar a descrição do problema junto do identificador.

### 11.3 Backfill de _extracted_at

Em 29/12/2026 foi executado MERGE UPDATE-only para preencher o metadado nos dois primeiros lotes v2 que tinham envelopes disponíveis. Foram atualizadas 10 linhas por tabela (20 no total), sem inserções ou exclusões, com timestamps iguais aos envelopes e zero divergências na comparação. Permanecem NULL apenas os 10 registros do lote legado por tabela, pois não há envelope original disponível para recuperar o horário de extração. Não foi realizada limpeza das duplicatas históricas da Bronze.

### 11.4 Execução final de confirmação

O Job 533699613715352 executou:

| Run ID | Data | Duração | Estado |
|---|---|---:|---|
| 117857911756924 | 30/12/2026 | 181 s | SUCCESS, 5/5 tarefas |
| 875368939937998 | 30/12/2026 | 186,7 s | SUCCESS, 5/5 tarefas — execução de entrega |

No run de entrega: Landing 14 JSON/7 pares; Bronze 40 registros por tabela; Silver dimensão/fato 5/360 com 360 chaves únicas e zero órfãos; Gold dimensão/fato/agregado 5/360/15; zero divergências Silver→Gold e no recálculo do agregado; comentários UC 7/7 tabelas e 95/95 colunas. Time Travel foi validado; nenhuma operação destrutiva foi executada.

### 11.5 Conclusão atualizada

A auditoria de 24/12 identificou problemas reais no estado inicial. Os problemas de idempotência da Bronze, preservação da Landing e cobertura de comentários foram corrigidos e verificados. Os refinamentos posteriores de ingestão sem persistência parcial e deduplicação determinística Silver também foram testados e incluídos na execução final bem-sucedida.

Permanecem como limitações ou evoluções: OPTIMIZE sem compactação efetiva no volume atual, Job manual ONE_TIME, ausência de teste de falha no processamento Bronze/Silver, retenção definitiva da Landing ainda não formalizada, forecast_days=1, dimensão sem SCD e metadados _extracted_at irrecuperáveis no lote legado. O ponto P8 original (page_size) exige conferência específica do código se for necessário declará-lo resolvido.

**Conclusão:** esta auditoria continua válida como registro do diagnóstico inicial de 24/12/2026. Para o estado de entrega em 30/12/2026, utilizar esta seção 11 em conjunto com o Relatório Final FT03 e o Status de Implementação.