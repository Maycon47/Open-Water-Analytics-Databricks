# Implantacao do Workflow

Este pacote foi organizado para o repositorio `Open-Water-Analytics-Databricks`.

## Copia dos arquivos

- Copie `databricks.yml` para a raiz do repositorio.
- Copie `workflows/open_water_analytics_job.yml` para a pasta `workflows` ja existente.

## Requisitos

Os notebooks devem estar disponiveis no Workspace nos caminhos definidos no YAML. Confirme os caminhos antes do deploy. O pacote define o Job, nao reimporta os notebooks.

## Implantacao

Instale a Databricks CLI e autentique no workspace. Consulte:
https://docs.databricks.com/aws/en/dev-tools/cli/install

Depois, no terminal do VS Code, na raiz do repositorio:

```bash
databricks auth login --host https://<URL-DO-SEU-WORKSPACE>
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

A primeira implantacao cria a definicao do Job, mas nao inicia automaticamente a execucao. Revise a DAG em Jobs & Pipelines antes de executar.
