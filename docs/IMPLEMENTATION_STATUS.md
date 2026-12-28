# Status de implementação

> Atualizado em 28/12/2026, após a execução final end-to-end (job `533699613715352`, run `378977879179260`, SUCCESS). O princípio original deste documento é mantido: **nenhum item é marcado como concluído sem execução comprovada** — e as execuções abaixo estão comprovadas.

| Componente | Artefato | Status | Evidência |
|---|---|---|---|
| Setup Unity Catalog | Notebook `00_environment_setup` | Concluído (em uso comprovado) | Catálogo `open_water_analytics`, schemas `bronze`/`silver`/`gold` e Volume `bronze.landing` utilizados por todas as cargas |
| Ingestão APIs | Notebook `01_api_ingestion` (v2) | Executado com sucesso | Execuções interativas de 24/12 (3 lotes) + tarefa `ingestion` do run `378977879179260` (83 s, SUCCESS) |
| Landing JSON | Notebook `01_api_ingestion` | Executado | Um par de arquivos por execução com `batch_id`; lote `20261228T144223449444Z` gerado na execução final |
| Bronze Delta | Notebook `02_bronze_processing` (v2) | Executado com sucesso | Tarefa `bronze` (26 s, SUCCESS); 30 registros/tabela, 5 lotes rastreáveis por `_source_file`, MERGE insert-only |
| Silver MERGE | Notebook `03_silver_transformation` | Executado com sucesso | Tarefa `silver` (20 s, SUCCESS); dim 5, fact 240 |
| Gold dimensional | Notebook `04_gold_analytics` | Executado com sucesso | Tarefa `gold` (16 s, SUCCESS); 5 / 240 / 10 |
| Delta history / Time Travel / OPTIMIZE | Notebook `05_delta_governance` | Executado com sucesso | Tarefa `delta_governance` (22 s, SUCCESS); DESCRIBE HISTORY, Time Travel, OPTIMIZE e comentários de tabela/coluna aplicados; VACUUM não executado |
| Workflow multi-task | Job `533699613715352` (DAB `workflows/open_water_analytics_job.yml`) | Executado com sucesso | Runs `492891695845760` (24/12, SUCCESS, 173 s) e `378977879179260` (28/12, SUCCESS, ~181 s) |
| Evidências DAG/sucesso | `docs/RELATORIO_FINAL_FT03.md` | Geradas | Durações por tarefa, contagens por tabela, lotes de Landing e estado final registrados |

## Observações

* Os módulos `src/` (extraction/transformation/quality) **não são utilizados** pelo Workflow implantado — todas as tarefas são `notebook_task`. Permanecem no repositório como referência modular.
* Correções P1/P2 (idempotência da Bronze e preservação da Landing) implementadas e testadas em 24/12 (T1–T5) e validadas no Workflow em 28/12 (T6–T7). Detalhes: `docs/relatorio_tecnico_ingestao_bronze_p1_p2.md`.

## Pendências pós-execução (não são falhas da execução de 28/12)

1. Backfill de `_extracted_at` nos lotes anteriores à criação da coluna (pendente de decisão).
2. Decisão sobre a limpeza das duplicatas históricas da Bronze (preservadas por decisão).
3. Formalização da política de retenção da Landing.
4. ~~Atualização dos caminhos de notebook no job após a reorganização em `notebooks/0X_*/`~~ — **resolvida em 28/12/2026**: `workflows/open_water_analytics_job.yml` atualizado e bundle reimplantado no dev; job `533699613715352` atualizado in place, com ID, dependências, parâmetros e `max_concurrent_runs=1` preservados.
5. Job permanece ONE_TIME (sem agendamento automático).
6. Testes de falha simulada (T8/T9) não executados.
