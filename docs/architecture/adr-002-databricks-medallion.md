# ADR-002 — Pipeline Medalhão no Databricks

**Status:** Proposto.  
**Contexto:** o desafio exige REST, Unity Catalog, Delta, PySpark e Workflows.  
**Decisão:** Volume para JSON Landing; tabelas Delta gerenciadas nos schemas Bronze, Silver e Gold; Workflow sequencial.  
**Justificativa:** separação entre origem, refinamento e consumo, com rastreabilidade e reprocessamento.  
**Consequências:** requer permissões de escrita e execução ordenada. Histórico Time Travel depende da retenção Delta.  
**Alternativas:** Parquet e armazenamento local não foram escolhidos por não atenderem tão diretamente à governança Delta/Unity Catalog.
