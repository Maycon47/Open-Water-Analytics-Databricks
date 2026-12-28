# Estratégia de Correção P1 e P2 — Open Water Analytics

**Data:** 2026-12-24 · **Status:** ⏳ PROPOSTA — aguardando aprovação. Nenhuma alteração foi aplicada nos notebooks, tabelas, arquivos ou no job.

**Arquivos desta proposta (em `docs/correcoes_p1_p2/`):**

| Arquivo | Conteúdo |
|---|---|
| `estrategia_correcao_p1_p2.md` | Este documento |
| `01_api_ingestion_v2.py` | Notebook 01 completo proposto (correção P2) |
| `02_bronze_processing_v2.py` | Notebook 02 completo proposto (correção P1) |
| `01_api_ingestion_v1_original.py` | Versão original do notebook 01 (preservada para comparação) |
| `02_bronze_processing_v1_original.py` | Versão original do notebook 02 (preservada para comparação) |

---

## 1. Diagnóstico do código atual

### Notebook `01_api_ingestion` (P2 — sobrescrita do landing)

Célula 6 (persistência USGS):

```python
stamp = datetime.now(timezone.utc).isoformat()
usgs_dir = f"{LANDING}/usgs/ingestion_date={run_date}"
usgs_path = f"{usgs_dir}/monitoring_locations.json"      # nome FIXO
dbutils.fs.put(usgs_path, json.dumps({...}), True)          # overwrite=True
```

Célula 7: mesmo padrão para `open_meteo/.../weather_forecasts.json`.

**Problema:** o nome do arquivo é fixo por `run_date`. Duas execuções no mesmo dia gravam no MESMO caminho com `overwrite=True` — o envelope anterior (raw) é perdido. Evidência da auditoria: o arquivo atual no volume carrega `extracted_at_utc = 20:54:05Z` (job), tendo substituído o envelope das 19:11 (execução manual).

### Notebook `02_bronze_processing` (P1 — Bronze não idempotente)

Célula 3: leitura de UM caminho fixo (`monitoring_locations.json` / `weather_forecasts.json`) e `_source_file` como literal do caminho.

Célula 4:

```python
(usgs_bronze.write.format("delta").mode("append")
 .saveAsTable("open_water_analytics.bronze.usgs_monitoring_locations"))
```

**Problema:** `mode("append")` reinsere todas as linhas a cada execução. Evidência da auditoria: 5 entidades distintas, 10 linhas por tabela Bronze (duas execuções: manual 19h + job 20h), mesmo `_source_file` nos dois lotes. As duplicatas só são neutralizadas a jusante (dedup na Silver).

**Correlação entre P1 e P2:** o P1 é agravado pelo design de leitura de caminho fixo — não há como distinguir lote de lote. Corrigir P2 (arquivos únicos) fornece a chave de lote (`_source_file`) que torna o P1 trivialmente resolvível.

---

## 2. Estratégia técnica proposta

### P2 — Lotes únicos no landing (notebook 01)

1. Cada execução calcula um **identificador único de execução**: `exec_id = strftime("%Y%m%dT%H%M%S%fZ")` (timestamp UTC com microssegundos — colisão praticamente impossível).
2. Nomes de arquivo passam a ser `monitoring_locations_{exec_id}.json` e `weather_forecasts_{exec_id}.json`, mantendo a partição por diretório `ingestion_date={run_date}`.
3. O envelope ganha o campo `ingestion_id` (além de `extracted_at_utc` e `records`), pareando os dois arquivos de uma mesma execução.
4. `overwrite=True` é mantido (idempotência da PRÓPRIA execução em retentativas) — agora seguro porque o nome é único.

**Efeito:** nova extração no mesmo dia = novo arquivo; envelope anterior preservado; rastreabilidade individual por execução.

### P1 — Bronze idempotente (notebook 02)

1. **Leitura por diretório** (não por caminho fixo): `spark.read.option("multiLine", True).json(".../ingestion_date={run_date}")` processa TODOS os envelopes do dia — antigos e novos.
2. **`_source_file` real** via `input_file_name()` (normalizado sem prefixos `dbfs:`/`file:`), e **`_extracted_at`** propagado do envelope — rastreabilidade de lote no nível da linha.
3. **Gravação com MERGE insert-only** por (`_source_file`, `monitoring_location_number`):
   * arquivo já ingerido → linhas encontram correspondência → **nenhuma inserção** (reprocessamento seguro);
   * arquivo novo → `_source_file` inexistente → **todas as linhas entram** como lote independente (histórico preservado);
   * sem cláusula `whenMatched` → linhas existentes nunca são alteradas nem duplicadas;
   * primeira execução (tabela inexistente) mantém `saveAsTable` original.
4. Widgets (`run_date`) e assinatura do job permanecem idênticos — **sem alteração no workflow/bundle**.

**Decisão de design (alternativa descartada):** anti-join de `_source_file` + `append` alcançaria o mesmo resultado, mas não é atômico (janela entre verificação e gravação) e depende da serialização do job (`max_concurrent_runs=1`). O MERGE insert-only é transacional e idiomático no Delta Lake; linhas duplicadas EXISTENTES na tabela-alvo (o lote histórico de 10 linhas) são inofensivas porque não há cláusula de update.

**Compatibilidade com arquivos legados:** os arquivos de nome fixo (`monitoring_locations.json`, `weather_forecasts.json`) existentes no landing serão lidos pela leitura por diretório. Como as linhas atuais da Bronze já carregam exatamente esses caminhos em `_source_file`, o MERGE os reconhece como já ingeridos → nenhuma duplicação (coberto pelo teste T4).

---

## 3. Explicação das alterações (célula a célula)

### `01_api_ingestion_v2.py`
| Célula | Alteração |
|---|---|
| 1 (md) | Nota v2 adicionada ao cabeçalho |
| 2–5 | **Nenhuma** (widgets, HTTP client, paginação, seleção ST permanecem idênticos) |
| 6 | `exec_ts`/`exec_id` derivados do `stamp`; arquivo → `monitoring_locations_{exec_id}.json`; envelope ganha `ingestion_id` |
| 7 | Idem para `weather_forecasts_{exec_id}.json` (mesmo `exec_id`, pareando os dois arquivos); `print` inclui `ingestion_id` |
| 8 (md) | Conclusão atualizada |

### `02_bronze_processing_v2.py`
| Célula | Alteração |
|---|---|
| 1 (md) | Cabeçalho atualizado (estratégia idempotente) |
| 2 | Import de `DeltaTable`; adiciona `cat` (nomes de tabela em um único lugar) |
| 3 | `read_landing(source_dir)`: leitura do DIRETÓRIO, `_source_file` via `input_file_name()` normalizado, `_extracted_at` do envelope, explode preservado |
| 4 | `load_bronze_idempotent(df, target, key_cols)`: MERGE insert-only por (`_source_file`, chave natural); criação da tabela preservada no primeiro run; `display` final mostra contagem POR LOTE (evidência de execução) |
| 5 (md) | Conclusão atualizada (inclui nota sobre duplicatas históricas preservadas) |

**Inalterados por design:** `00_environment_setup`, `03_silver_transformation`, `04_gold_analytics`, `05_delta_governance`, job `533699613715352`, bundle, parâmetros (`max_locations`, `page_size`, `run_date`), nomes de tabelas e schemas das colunas de negócio da Bronze.

**Nota de schema:** a Bronze ganha a coluna `_extracted_at` (metadado de auditoria). A Silver seleciona colunas explicitamente (`monitoring_location_number`, `latitude`, etc.), portanto não é afetada. As colunas exigidas `_ingestion_ts` e `_source_file` são mantidas (o `_source_file` passa a distinguir lotes, que é exatamente o objetivo).

---

## 4. Testes a executar (após aprovação e aplicação)

Executar em ordem; registrar evidências (contagens e `_source_file`) após cada passo.

| # | Teste | Procedimento | Resultado esperado |
|---|---|---|---|
| T1 | Sobrescrita eliminada | Executar o notebook 01 v2 duas vezes no mesmo `run_date` (interativo, sem job) | Dois pares de arquivos distintos no landing; nenhum arquivo anterior perdido |
| T2 | Reprocessamento sem duplicação | Executar o notebook 02 v2 DUAS vezes sem nova ingestão | Contagens da Bronze idênticas antes/depois (MERGE não insere nada na 2ª passada) |
| T3 | Nova extração como lote independente | Executar 01 v2 (novo `exec_id`) + 02 v2 | Bronze: +5 linhas USGS e +5 Open-Meteo com o NOVO `_source_file`; lotes anteriores intactos; `groupBy("_source_file")` mostra 1 grupo por arquivo |
| T4 | Compatibilidade com legado | Na primeira execução do 02 v2, conferir que os arquivos legados (`monitoring_locations.json`) não geram novas linhas | Contagem inalterada para os `_source_file` legados (valida a normalização do `input_file_name`); caso o esquema difira, haveria no máximo 1 lote duplicado — detectável e reversível via Time Travel |
| T5 | Metadados preservados | Consultar `_ingestion_ts`, `_source_file`, `_extracted_at` nas duas tabelas | Sem nulos; `_ingestion_ts` ≠ `_extracted_at` (carga vs. extração); 1 `_source_file` distinto por lote |
| T6 | Efeito a jusante (Silver/Gold) | Executar os notebooks 03 e 04 (ou o job completo, após aprovação) | Silver permanece 5/120 (MERGE atualiza valores); Gold permanece 5/120/5; nenhuma quebra de schema |
| T7 | Job/bundle inalterados | Reprocessar o job com os parâmetros atuais | Executa com sucesso com as cinco tarefas; parâmetros `max_locations=5`, `page_size=100`, `run_date` dinâmico seguem funcionando |

Consultas de verificação:

```sql
-- Lotes por arquivo (rastreabilidade)
SELECT _source_file, COUNT(*) FROM open_water_analytics.bronze.usgs_monitoring_locations GROUP BY 1 ORDER BY 1;
SELECT _source_file, COUNT(*) FROM open_water_analytics.bronze.open_meteo_forecasts GROUP BY 1 ORDER BY 1;

-- Duplicatas por lote (deve ser 0)
SELECT _source_file, monitoring_location_number, COUNT(*)
FROM open_water_analytics.bronze.usgs_monitoring_locations GROUP BY 1,2 HAVING COUNT(*) > 1;
```

---

## 5. Riscos de compatibilidade

| # | Risco | Probabilidade | Impacto | Mitigação |
|---|---|---|---|---|
| R1 | `input_file_name()` retornar esquema distinto (`dbfs:`, `file:`) e não casar com os literais históricos | Baixa | 1 lote legado reingerido (duplicado 1×) | Normalização por regex já no código + teste T4; reversível via Time Travel |
| R2 | Arquivo não-JSON no diretório do dia quebrar a leitura | Muito baixa (volume exclusivo do pipeline) | Falha da tarefa bronze | Se ocorrer, filtrar por glob `*.json` na leitura |
| R3 | MERGE com linhas duplicadas existentes na tabela-alvo | Nenhuma | N/A | Sem `whenMatched`, linhas correspondentes apenas não recebem ação — sem erro e sem alteração |
| R4 | Duas execuções simultâneas do 02 (fora do job) gerarem corrida | Baixa | Duplicatas de lote | Job tem `max_concurrent_runs=1`; em uso interativo, não rodar o 02 em paralelo |
| R5 | Coluna nova `_extracted_at` na Bronze | Nenhuma esperada | Silver ignora (select explícito) | Teste T6 confirma |
| R6 | Nomes de arquivos antigos (fixos) permanecem no landing | — | Comportamento | São tratados como lotes já ingeridos (T4); podem ser arquivados futuramente, sem exclusão agora |
| R7 | Duplicatas históricas (10 linhas) continuam na Bronze | — | Estético/contagem | Exigiria DELETE/restore — fora de escopo desta etapa; proposta futura mediante aprovação específica |

---

## 6. Plano de aplicação (após aprovação)

1. Substituir o conteúdo das células alteradas dos notebooks `01_api_ingestion` e `02_bronze_processing` (edição via editAsset, preservando caminhos e nomes — nada muda no job/bundle).
2. Executar os testes T1–T5 em modo interativo (sem disparar o job).
3. Com T1–T5 verdes, executar o job completo (T6/T7) — mediante aprovação explícita, pois envolve reingestão.
4. Registrar evidências no FT03.

**Pendências explicitamente fora do escopo desta proposta:** limpeza das duplicatas históricas da Bronze (R7), políticas de retenção do landing (arquivos crescem um par por execução), alterações em Silver/Gold/Workflow.

---

*Aprovando, responder para que as alterações sejam aplicadas aos notebooks existentes. Nada será modificado no ambiente antes disso.*
