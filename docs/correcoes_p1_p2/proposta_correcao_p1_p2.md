# Proposta de Correção P1 e P2 — Open Water Analytics

**Data:** 2026-12-24 · **Status:** ⏳ PROPOSTA — aguardando aprovação explícita. Nenhum notebook, tabela, arquivo ou job foi alterado; o pipeline não foi executado.

**Documentos desta pasta (`docs/correcoes_p1_p2/`):**

| Arquivo | Conteúdo |
|---|---|
| `proposta_correcao_p1_p2.md` | **Este documento** — análise A–G completa (consolida e substitui `estrategia_correcao_p1_p2.md`, primeira iteração) |
| `01_api_ingestion_v2.py` | Notebook 01 completo proposto (P2) |
| `02_bronze_processing_v2.py` | Notebook 02 completo proposto (P1) |
| `01_api_ingestion_v1_original.py` | Original do notebook 01 (preservado para comparação/diff) |
| `02_bronze_processing_v1_original.py` | Original do notebook 02 (preservado para comparação/diff) |

---

## A. Diagnóstico

### A.1 P2 — Sobrescrita do landing (`01_api_ingestion`, células 6 e 7)

Trecho responsável (célula 6; célula 7 repete o padrão para Open-Meteo):

```python
stamp = datetime.now(timezone.utc).isoformat()
usgs_dir = f"{LANDING}/usgs/ingestion_date={run_date}"
usgs_path = f"{usgs_dir}/monitoring_locations.json"          # nome FIXO por run_date
dbutils.fs.put(usgs_path, json.dumps({...}), True)           # overwrite=True
```

**Causa técnica:** o nome do arquivo é função apenas de `run_date` (data). Duas execuções no mesmo dia resolvem para o MESMO caminho; o terceiro argumento `True` de `dbutils.fs.put` ativa a sobrescrita incondicional. O envelope de `extracted_at_utc` (19:11, execução manual) foi destruído pelo envelope do job (20:54) — evidência coletada na auditoria.

**Impactos e riscos:** perda do raw anterior (viola o princípio de imutabilidade do landing); impossibilidade de auditar/reprocessar uma extração específica; se a extração falhar no meio (por exemplo, após gravar o USGS e antes do Open-Meteo), a execução parcial substitui dados bons.

### A.2 P1 — Bronze não idempotente (`02_bronze_processing`, células 3 e 4)

Trecho responsável (célula 4):

```python
(usgs_bronze.write.format("delta").mode("append")
 .saveAsTable("open_water_analytics.bronze.usgs_monitoring_locations"))
(weather_bronze.write.format("delta").mode("append")
 .saveAsTable("open_water_analytics.bronze.open_meteo_forecasts"))
```

**Causa técnica:** `mode("append")` reinsere TODAS as linhas do(s) arquivo(s) lido(s) a cada execução, sem qualquer verificação de lote. Agravante estrutural (célula 3): a leitura usa um **caminho fixo** (`.../monitoring_locations.json`) e grava `_source_file` como literal — não há como distinguir lote de lote, então mesmo um mecanismo de dedup não teria chave de lote confiável.

**Evidência:** 10 linhas / 5 chaves distintas por tabela Bronze (execução manual 19h + job 20h, mesmo `_source_file`), confirmado na auditoria.

**Impactos e riscos:** crescimento descontrolado em reexecuções; contagens da Bronze deixam de refletir a realidade; `_ingestion_ts` não permite separar lotes; custo de armazenamento; análise forense impossível.

**Correlação:** P1 e P2 compartilham a raiz — ausência de identidade de lote. Corrigir P2 fornece a chave (`_source_file` único por execução) que torna P1 resolvível com MERGE trivial.

---

## B. Alternativas técnicas

### B.1 Identidade de lote / arquivo único (P2)

| # | Alternativa | Vantagens | Desvantagens | Avaliação |
|---|---|---|---|---|
| A1 | **`batch_id` temporal** — timestamp UTC com microssegundos (`%Y%m%dT%H%M%S%fZ`) no nome do arquivo e no envelope | Zero colisão prática; ordenável e legível (cronologia visível no diretório); sem estado a gerenciar; a própria forma do nome é metadado | Exige relógio (NTP do Databricks — confiável); dois cliques no mesmo microssegundo teoricamente colidem (irrelevante aqui) | **RECOMENDADA** |
| A2 | UUID4 (`uuid.uuid4()` no nome) | Colisão impossível | Não ordenável nem legível; rastreabilidade depende de abrir o envelope; sem significado temporal | Viável, inferior |
| A3 | Hash de conteúdo (SHA-256) no nome/identidade | Detectaria conteúdo idêntico entre execuções | **Reprovada como identidade de lote**: uma NOVA extração com conteúdo idêntico (ex.: mesma previsão do dia) produz o mesmo hash e seria tratada como replay — viola o requisito “nova extração deve ser preservada mesmo com conteúdo idêntico”. Útil apenas como checksum complementar | Reprovada |
| A4 | Tabela de controle/contador de lotes | Ledger explícito | Novo objeto a gerenciar, sincronização extra, ponto único de falha; desnecessário quando o próprio arquivo carrega a identidade | Descartada |

**Decisão:** A1. O `batch_id` temporal é simultaneamente identificador de execução, de lote e de arquivo — três papéis, um conceito, sem estado adicional.

### B.2 Escrita idempotente na Bronze (P1)

| # | Alternativa | Vantagens | Desvantagens | Avaliação |
|---|---|---|---|
| B1 | **MERGE insert-only** por (`_source_file`, chave natural) | Atômico e transacional; idiomático Delta; reprocessamento = no-op exato; nova extração = lote novo; sem `whenMatched` → linhas existentes nunca alteradas | Exige chave correta por fonte (ver granularidade abaixo) | **RECOMENDADA** |
| B2 | Anti-join de `_source_file` + `append` | Simples de raciocinar | Não atômico (janela entre verificação e gravação); depende de serialização externa (`max_concurrent_runs=1`) | Plausível, inferior |
| B3 | Tabela de controle de lotes processados | Ledger explícito de lotes | Objeto novo + transação extra (ler controle, gravar bronze, atualizar controle) — mais superfície de falha | Descartada |
| B4 | `overwrite` por partição (`replaceWhere`) | Idempotente por particão | Bronze não é particionada; exigiria reestruturar as tabelas (viola “preservar estrutura/nomes”); regrava arquivos e polui histórico | Descartada |

**Granularidade por fonte (exigência da análise):**

* `bronze.usgs_monitoring_locations`: 1 linha por **localidade** por lote → chave (`_source_file`, `monitoring_location_number`) é exata.
* `bronze.open_meteo_forecasts`: 1 linha por **localidade** por lote — as 24 previsões horárias permanecem **aninhadas** em `weather_response` (struct) na Bronze. A chave (`_source_file`, `monitoring_location_number`) respeita essa granularidade. **Alerta documentado no código:** se a Bronze um dia achatasse a granularidade horária (uma linha por hora), a chave deveria incluir o horário de previsão — o desaninhamento por hora é responsabilidade da **Silver** (`posexplode`), onde a chave já é (`location_id`, `forecast_time_utc`). Ou seja: nenhuma chave natural simplificada foi aplicada sem respeito à granularidade.

---

## C. Arquitetura recomendada

```
Execução (job ou manual)
   │  batch_id = timestamp UTC µs  (ex.: 20261224T205405123456Z)
   ├─► landing/usgs/ingestion_date=YYYY-MM-DD/monitoring_locations_{batch_id}.json
   └─► landing/open_meteo/ingestion_date=YYYY-MM-DD/weather_forecasts_{batch_id}.json
        envelope: {extracted_at_utc, batch_id, records}

02_bronze (v2)
   │  leitura do DIRETÓRIO ingestion_date={run_date} (todos os lotes do dia)
   │  _source_file = input_file_name() normalizado (caminho REAL, sem dbfs:/file:)
   │  _extracted_at = extracted_at_utc do envelope
   ▼
  MERGE insert-only por (_source_file, monitoring_location_number)
   ├─ arquivo já ingerido  → 0 inserções (replay seguro)
   └─ arquivo novo         → todas as linhas (lote novo preservado, mesmo conteúdo idêntico)
```

**Gestão do identificador de lote:** o `batch_id` nasce na ingestão, é embutido no nome do arquivo (visível no diretório), no envelope (legível sem processar) e — transitivamente — no `_source_file` de cada linha Bronze. A execução → arquivo → registros é uma cadeia única, verificável por SQL (seção E). O mesmo `batch_id`pareia os dois arquivos de uma execução.

**Preservação de arquivos:** nome único por execução ⇒ `dbutils.fs.put(..., True)` só pode sobrescrever o arquivo da PRÓPRIA execução (útil em retentativa da mesma execução). Arquivos de execuções anteriores são intocáveis por construção.

**Evitar duplicidade:** MERGE insert-only (B1) — o replay encontra correspondência (`_source_file` já presente) e não insere; nova extração tem `_source_file` inédito e entra inteira.

### Cenários de aceite (comportamento esperado)

| Cenário | Comportamento com a proposta |
|---|---|
| Primeira ingestão | Arquivos `*_{batch_id}.json` únicos; Bronze recebe o lote (tabela nova: `saveAsTable`, como hoje) |
| Replay do mesmo lote | Notebook 02 reexecuta sobre os mesmos arquivos → MERGE não insere nada; contagens idênticas |
| Nova ingestão no mesmo dia | Novo par de arquivos com novo `batch_id`; Bronze +5/+5 linhas com novo `_source_file`; lotes anteriores intactos |
| Nova ingestão em outro dia | Novo diretório `ingestion_date=YYYY-MM-DD`; organização por fonte e data preservada |
| Falha durante a ingestão | Arquivos anteriores intactos (nome único); execução parcial pode sobrescrever apenas os próprios arquivos do `batch_id` corrente |
| Falha no processamento Bronze | MERGE é transacional: ou o lote entra inteiro ou não entra; reprocessar o notebook 02 é seguro (replay = no-op) |
| Execução pelo Workflow | Parâmetros inalterados (`run_date`, `max_locations`, `page_size`); bronze lê o diretório do `run_date` dinâmico — nada muda no job/bundle |

---

## D. Código proposto

Notebooks completos salvos nesta pasta (não gravados sobre os originais):

* `01_api_ingestion_v2.py` — células 2–5 idênticas ao original (widgets, cliente HTTP, paginação, seleção ST); células 6–7 alteradas para `batch_id` + nome de arquivo único + envelope com `batch_id`.
* `02_bronze_processing_v2.py` — célula 2 ganha import de `DeltaTable`; célula 3 lê o **diretório** do dia com `_source_file` via `input_file_name()` normalizado e `_extracted_at` do envelope; célula 4 substitui `append` por `load_bronze_idempotent` (MERGE insert-only) com comentário de granularidade por fonte; células markdown atualizadas.

Células-chave alteradas (ilustração; o resto está nos arquivos):

```python
# 01 | célula 6 (P2)
batch_ts = datetime.now(timezone.utc)
stamp = batch_ts.isoformat()
batch_id = batch_ts.strftime("%Y%m%dT%H%M%S%fZ")
usgs_path = f"{usgs_dir}/monitoring_locations_{batch_id}.json"
dbutils.fs.put(usgs_path, json.dumps({"extracted_at_utc": stamp, "batch_id": batch_id, "records": selected}, ...), True)

# 02 | célula 4 (P1)
def load_bronze_idempotent(df, target, key_cols):
    if not spark.catalog.tableExists(target):
        df.write.format("delta").mode("overwrite").saveAsTable(target)
    else:
        condition = " AND ".join([f"t.`{c}` = s.`{c}`" for c in key_cols])
        (DeltaTable.forName(spark, target).alias("t")
         .merge(df.alias("s"), condition)
         .whenNotMatchedInsertAll()
         .execute())
```

**Preservado por design:** nomes de arquivos/notebooks/tabelas, widgets e defaults, notebook 00/03/04/05, definição do Workflow/bundle, schema de negócio da Bronze. **Adições justificadas:** campo `batch_id` no envelope e coluna `_extracted_at` na Bronze (metadados de auditoria; a Silver seleciona colunas explicitamente e não é afetada).

---

## E. Plano de testes (após aprovação)

| # | Objetivo | Procedimento | Resultado esperado |
|---|---|---|---|
| T1 | Unicidade dos arquivos Landing | Executar 01 v2 duas vezes no mesmo `run_date` (interativo) | 2 pares `*_{batch_id}.json` distintos; nenhum arquivo anterior perdido |
| T2 | Idempotência da Bronze | Executar 02 v2 duas vezes sem nova ingestão | Contagens idênticas (MERGE não insere na 2ª passada) |
| T3 | Nova extração preservada | Executar 01 v2 + 02 v2 (novo `batch_id`) | Bronze +5/+5 com novo `_source_file`; lotes anteriores intactos; 1 grupo por arquivo em `groupBy("_source_file")` |
| T4 | Compatibilidade com legado | Primeira execução do 02 v2: arquivos legados de nome fixo não geram novas linhas | Contagens inalteradas para `_source_file` legados (valida normalização de `input_file_name`); se divergir, no máximo 1 lote duplicado — detectável e reversível via Time Travel |
| T5 | Metadados e rastreabilidade | Consultar `_ingestion_ts`, `_source_file`, `_extracted_at` | Sem nulos; `_extracted_at` (extração) ≠ `_ingestion_ts` (carga); `batch_id` do nome do arquivo = `batch_id` do envelope |
| T6 | Compatibilidade Silver/Gold | Executar 03 e 04 | Silver 5/120 (MERGE atualiza valores); Gold 5/120/5; sem quebra de schema |
| T7 | Workflow | Reprocessar o job (mediante aprovação) | 5 tarefas SUCCESS; parâmetros funcionam inalterados |
| T8 | Falha na ingestão | Simular erro após gravar o USGS (ex.: abortar antes do Open-Meteo) | Arquivo USGS do `batch_id` corrente pode ser sobrescrito na retentativa; nenhum outro arquivo é afetado |
| T9 | Falha no Bronze | Simular falha no MERGE e reprocessar | Nenhum lote parcial; reprocessamento recupera sem duplicar |

Consultas SQL de validação:

```sql
-- Rastreabilidade de lotes (1 grupo por arquivo)
SELECT _source_file, COUNT(*) FROM open_water_analytics.bronze.usgs_monitoring_locations GROUP BY 1 ORDER BY 1;
SELECT _source_file, COUNT(*) FROM open_water_analytics.bronze.open_meteo_forecasts GROUP BY 1 ORDER BY 1;

-- Idempotência: duplicatas por lote (esperado 0)
SELECT _source_file, monitoring_location_number, COUNT(*) FROM open_water_analytics.bronze.usgs_monitoring_locations
GROUP BY 1,2 HAVING COUNT(*) > 1;

-- Rastreabilidade execução → arquivo → Bronze (batch_id do nome presente em todas as linhas do lote)
SELECT _source_file, MIN(_extracted_at), MAX(_extracted_at), COUNT(*)
FROM open_water_analytics.bronze.open_meteo_forecasts GROUP BY 1;
```

Resultados numéricos esperados por tabela após T3: `usgs_monitoring_locations` = 10 (legado) + 5 (novo lote) = 15 linhas / 6 `_source_file` distintos; `open_meteo_forecasts` idem; chaves distintas por lote = 5 (sem duplicata intra-lote).

---

## F. Riscos e impactos

| Área | Impacto | Mitigação |
|---|---|---|
| Dados existentes na Bronze (10 linhas duplicadas) | Nenhum na aplicação: MERGE insert-only não altera linhas existentes; as duplicatas históricas permanecem (restrição de não-exclusão) | Etapa futura separada, com aprovação específica (ex.: reescrita via Time Travel), se desejado |
| Silver e Gold | Nenhum esperado: Silver seleciona colunas explicitamente; dedup/MERGE da Silver neutra os lotes repetidos | T6 |
| Histórico Delta | Novas versões `MERGE` nos históricos (positivo: mais janela de Time Travel); nenhum VACUUM/OPTIMIZE envolvido | — |
| Workflow | Nenhum: parâmetros e DAG inalterados; 02 continua recebendo apenas `run_date` | T7 |
| Compatibilidade de `_source_file` | `input_file_name()` pode retornar esquema `dbfs:`/`file:` — normalização por regex no código; resíduo de risco se divergir dos literais históricos | T4; reversível via Time Travel |
| Leitura por diretório | Arquivo não-JSON no diretório do dia quebraria a leitura (probabilidade muito baixa: volume exclusivo do pipeline) | Se ocorrer, restringir leitura a glob `*.json` |
| Custos / Free Edition | Impacto desprezível: MERGE sobre tabelas minúsculas; landing cresce 1 par de arquivos pequenos (~8 KB) por execução — irrelevante para os limites do Free Edition | Política de arquivamento futuro, se necessário |

---

## G. Recomendação final

**A1 (batch_id temporal) + B1 (MERGE insert-only por `_source_file` + chave natural por granularidade).**

Justificativa técnica:

1. **Um conceito, três papéis** — o `batch_id` identifica execução, arquivo e lote, sem tabelas de controle nem estado adicional (A2/A4 perdem por rastreabilidade e complexidade).
2. **Replay ≠ nova extração** — o critério de duplicidade é o **arquivo** (`_source_file`), não o conteúdo. Isso atende exatamente ao requisito de preservar nova extração com conteúdo idêntico, que a alternativa de hash (A3) violaria.
3. **Atomicidade** — MERGE é transacional: lote entra inteiro ou não entra (falha no meio não gera estado parcial); o anti-join (B2) não garante isso.
4. **Compatibilidade total** — zero mudanças em widgets, job, bundle, Silver, Gold e nomes de objetos; a única evolução de schema é aditiva (`_extracted_at`).
5. **Granularidade respeitada** — chaves por fonte justificadas em análise (B.2), com alerta documentado no código para o cenário de achatamento horário futuro.

**Aguardando aprovação explícita.** Aprovando, as células alteradas serão aplicadas aos notebooks existentes e os testes T1–T5 executarão em modo interativo; o job completo (T6–T7) somente com aprovação adicional, pois envolve reingestão.
