# Status de implementação

> Atualizado em 28/12/2026, após a execução final end-to-end (job `533699613715352`, run `378977879179260`, SUCCESS). O princípio original deste documento é mantido: **nenhum item é marcado como concluído sem execução comprovada** — e as execuções abaixo estão comprovadas.
>
> Refinamento técnico de 29/12/2026: diagnóstico de governança/qualidade e aplicação de comentários no Unity Catalog registrados em `docs/RELATORIO_REFINAMENTO_FT03.md`.
> Refinamento de 29/12/2026 (Prompt Mestre 02): robustez **v3** da ingestão (extrair antes de persistir — nenhuma gravação se uma das APIs falhar) aplicada ao notebook `01_api_ingestion` e ao `src/extraction/pipeline.py` e testada controladamente (sem execução do workflow); avaliação do horizonte (`forecast_days`) e proposta de retenção da Landing registradas em `docs/RELATORIO_REFINAMENTO_FT03.md` §6.
> Finalização de 30/12/2026: correção **P9** (deduplicação Silver determinística) aplicada e comprovada (EXCEPT 0/0); **runs finais** `117857911756924` (verificação) e `875368939937998` (entrega, SUCCESS, 186,7 s, 5/5 tarefas); estado final Landing 14 arquivos / Bronze 40 (7 lotes) / Silver 5+360 / Gold 5+360+15, documentado em `docs/RELATORIO_FINAL_FT03.md` §15.

| Componente | Artefato | Status | Evidência |
|---|---|---|---|
| Setup Unity Catalog | Notebook `00_environment_setup` | Concluído (em uso comprovado) | Catálogo `open_water_analytics`, schemas `bronze`/`silver`/`gold` e Volume `bronze.landing` utilizados por todas as cargas |
| Ingestão APIs | Notebook `01_api_ingestion` (v3) | Executado com sucesso | Execuções interativas de 24/12 (3 lotes) + tarefas `ingestion` dos runs `378977879179260` (28/12) e `875368939937998` (30/12, 87 s, SUCCESS); v3 validada end-to-end — lotes pareados `20261230T182858881504Z` e `20261230T193323297843Z` |
| Landing JSON | Notebook `01_api_ingestion` | Executado | Um par de arquivos por execução com `batch_id`; lote `20261228T144223449444Z` gerado na execução final |
| Bronze Delta | Notebook `02_bronze_processing` (v2) | Executado com sucesso | Tarefa `bronze` do run `875368939937998` (29 s, SUCCESS); 40 registros/tabela, 7 lotes rastreáveis por `_source_file`, MERGE insert-only (replay comprovado no-op) |
| Silver MERGE | Notebook `03_silver_transformation` (v2 \| P9) | Executado com sucesso | Tarefa `silver` do run `875368939937998` (26 s, SUCCESS); dim 5, fact 360; deduplicação determinística P9 com idempotência comprovada (EXCEPT 0/0) |
| Gold dimensional | Notebook `04_gold_analytics` | Executado com sucesso | Tarefa `gold` do run `875368939937998` (20 s, SUCCESS); 5 / 360 / 15; recálculo do agregado = 0 divergências |
| Delta history / Time Travel / OPTIMIZE | Notebook `05_delta_governance` | Executado com sucesso | Tarefa `delta_governance` do run `875368939937998` (23 s, SUCCESS); DESCRIBE HISTORY, Time Travel e comentários de tabela/coluna aplicados (7/7 tabelas, 95/95 colunas); OPTIMIZE executado porém no-op (sem commit — tabela de arquivo único); VACUUM não executado |
| Workflow multi-task | Job `533699613715352` (DAB `workflows/open_water_analytics_job.yml`) | Executado com sucesso | Runs `492891695845760` (24/12, SUCCESS, 173 s), `378977879179260` (28/12, SUCCESS, ~181 s), `117857911756924` (30/12, SUCCESS, 181 s) e `875368939937998` (30/12, SUCCESS, 186,7 s — **entrega**, 5/5 tarefas) |
| Evidências DAG/sucesso | `docs/RELATORIO_FINAL_FT03.md` | Geradas | Durações por tarefa, contagens por tabela, lotes de Landing e estado final registrados |

## Observações

* Os módulos `src/` (extraction/transformation/quality) **não são utilizados** pelo Workflow implantado — todas as tarefas são `notebook_task`. Permanecem no repositório como referência modular.
* Correções P1/P2 (idempotência da Bronze e preservação da Landing) implementadas e testadas em 24/12 (T1–T5) e validadas no Workflow em 28/12 (T6–T7). Detalhes: `docs/relatorio_tecnico_ingestao_bronze_p1_p2.md`.

## Pendências pós-execução (não são falhas da execução de 28/12)

1. ~~Backfill de `_extracted_at`~~ — **resolvido em 29/12/2026, com aprovação expressa do usuário**: MERGE UPDATE-only por `_source_file` aplicado aos 2 primeiros lotes v2 (`20261224T221950750856Z`, `20261224T222128395319Z`); 10 linhas atualizadas por tabela (20 no total), 0 inserções/exclusões; timestamps idênticos aos envelopes (0 divergências por join); `EXCEPT` bidirecional prova que nenhum outro campo foi alterado; versões Delta v56 (usgs) e v17 (meteo), histórico preservado. Os 10 registros legados/tabela permanecem NULL por ausência de envelope (limitação documentada no comentário da coluna no UC). Evidências: `docs/RELATORIO_REFINAMENTO_FT03.md` §5.1.
2. Duplicatas históricas da Bronze — **diagnóstico completo em 29/12/2026** (§1.2): duplicatas USGS idênticas nos atributos de negócio; METEO carrega snapshots distintos por lote (comportamento esperado da camada bruta); impacto verificado na Silver/Gold = zero (chaves únicas, 0 órfãos, agregado consistente). Tratamento opcional proposto; decisão pendente.
3. Política de retenção da Landing — **proposta formalizada em 29/12/2026** (§6.5 do `docs/RELATORIO_REFINAMENTO_FT03.md`: retenção integral no FT03; gatilho de revisão em >500 MB ou >90 dias de lotes; arquivamento somente com aprovação expressa e após verificação da Bronze; nada excluído; VACUUM não executado). Decisão pendente.
4. ~~Atualização dos caminhos de notebook no job após a reorganização em `notebooks/0X_*/`~~ — **resolvida em 28/12/2026**: `workflows/open_water_analytics_job.yml` atualizado e bundle reimplantado no dev; job `533699613715352` atualizado in place, com ID, dependências, parâmetros e `max_concurrent_runs=1` preservados.
5. Job permanece ONE_TIME (sem agendamento automático).
6. Testes de falha simulada da Bronze/Silver (T8/T9) não executados. A falha parcial da **ingestão** (USGS ok + Open-Meteo falhando) foi testada e aprovada em 29/12/2026 (T-PARCIAL: 0 arquivos JSON gravados no lote falho, §6.3 do relatório de refinamento).
7. Comentários no Unity Catalog — **resolvido em 29/12/2026**: 94 `COMMENT ON` aplicados sem erros; verificação via `information_schema` confirma 7/7 tabelas e 95/95 colunas documentadas.
8. ~~`src/extraction/pipeline.py` (bundle) divergente do notebook 01 v2~~ — **resolvido em 29/12/2026**: módulo sincronizado no snapshot `.bundle` (sufixo `batch_id` nos nomes de arquivo, envelope com `batch_id`, arquivos USGS×Meteo pareados pelo mesmo `batch_id`, retorno com `usgs_file`/`weather_file`/`batch_id`, `ensure_ascii=False`), sem regressões e sem execução do workflow. Cópia para o repositório Git local permanece manual. Evidências: `docs/RELATORIO_REFINAMENTO_FT03.md` §5.2.
9. ~~Lote parcial USGS órfão quando a Open-Meteo falha (P8)~~ — **resolvido em 29/12/2026 (v3)**: notebook 01 (células 6-7) e `pipeline.py` reordenados para extrair antes de persistir, com validação da série horária Open-Meteo; testes controlados T1-T6 e T-PARCIAL aprovados (§6.2-6.3); Landing de produção inalterada (10 arquivos); workflow não reexecutado.
10. Horizonte meteorológico (`forecast_days=1`) avaliado em 29/12/2026 (§6.4): suficiente para as perguntas de negócio atuais; ampliação (3-7 dias) é decisão de negócio pendente — alteração mínima documentada, não aplicada.
11. ~~Risco P9 — `dropDuplicates` não determinístico na Silver~~ — **resolvido em 30/12/2026**: notebook 03 (células 3-4) com deduplicação determinística (`row_number` por chave, ordem `_ingestion_ts DESC, _source_file DESC`); comprovado por EXCEPT bidirecional 0/0 e pelos runs finais de 30/12.
12. Exportação dos artefatos finais ao GitHub (notebooks 01 v3 e 03 v2/P9, `src/extraction/pipeline.py` v3, documentação atualizada) — **pendente de autorização explícita**; nenhum commit/push realizado.
