# Arquitetura

```mermaid
flowchart TD
 A[USGS Monitoring Locations API] --> C[Python API clients]
 B[Open-Meteo Forecast API] --> C
 C --> D[Unity Catalog Volume - Landing JSON]
 D --> E[Bronze Delta - raw + audit]
 E --> F[Silver Delta - typed, validated, MERGE]
 F --> G[Gold Delta - dimension + fact + daily aggregate]
 G --> H[BI / SQL consumers]
 I[Databricks Workflow] --> C
 I --> E
 I --> F
 I --> G
```

Decisões: cinco localidades para reduzir volume; seleção determinística; forecast explicitamente identificado; Bronze preserva origem; Silver aplica regras técnicas; Gold modela localidade e previsão.
