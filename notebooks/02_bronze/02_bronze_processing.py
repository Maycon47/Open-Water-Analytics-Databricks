# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 | Bronze Processing (v2 — correção P1)
# MAGIC **Objetivo:** converter os JSONs de Landing em tabelas Delta gerenciadas, de forma idempotente.
# MAGIC **Estratégia:** ler **todos os envelopes do diretório da data de execução** (cada arquivo é um lote independente), preservar os atributos de origem e acrescentar metadados de auditoria (`_ingestion_ts`, `_source_file`, `_extracted_at`); gravar com **MERGE insert-only** por (`_source_file`, chave natural).
# MAGIC **Resultado esperado:** reprocessar um arquivo já ingerido não gera duplicatas; lotes novos entram como ingestões independentes, preservando o histórico da Bronze.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F
from delta.tables import DeltaTable
dbutils.widgets.text("run_date", datetime.now(timezone.utc).strftime("%Y-%m-%d"))
run_date = dbutils.widgets.get("run_date")
cat = "open_water_analytics"
landing = "/Volumes/open_water_analytics/bronze/landing"

# COMMAND ----------

# [v2 | P2] Lê TODOS os arquivos JSON do diretório da data de execução (não um caminho fixo).
# Cada arquivo é um lote independente; `_source_file` passa a ser o caminho REAL do arquivo
# (_metadata.file_path — UC não suporta input_file_name() — normalizado sem esquema dbfs:/file:)
# e o envelope carrega `_extracted_at` para rastreabilidade individual do lote.
# Compatível com os arquivos legados de nome fixo.
def read_landing(source_dir):
    envelope = spark.read.option("multiLine", True).json(source_dir)
    return (envelope.select(
            F.col("extracted_at_utc").cast("timestamp").alias("_extracted_at"),
            F.regexp_replace(F.col("_metadata.file_path"), r"^(dbfs:|file:)", "").alias("_source_file"),
            F.explode("records").alias("record"))
        .select("_extracted_at", "_source_file", "record.*")
        .withColumn("_ingestion_ts", F.current_timestamp()))

usgs_dir = f"{landing}/usgs/ingestion_date={run_date}"
weather_dir = f"{landing}/open_meteo/ingestion_date={run_date}"
usgs_bronze = read_landing(usgs_dir)
weather_bronze = read_landing(weather_dir)

# COMMAND ----------

# [v2 | P1] Coluna de metadado `_extracted_at` (aditiva): o serverless não suporta
# spark.databricks.delta.schema.autoMerge.enabled, portanto a coluna é criada via ALTER TABLE
# (chamada idempotente) antes do MERGE. Linhas já existentes ficam NULL até backfill aprovado.
def ensure_column(target, col_name, ddl):
    if spark.catalog.tableExists(target) and col_name not in spark.table(target).columns:
        spark.sql(f"ALTER TABLE {target} ADD COLUMN {col_name} {ddl}")

ensure_column(f"{cat}.bronze.usgs_monitoring_locations", "_extracted_at", "TIMESTAMP")
ensure_column(f"{cat}.bronze.open_meteo_forecasts", "_extracted_at", "TIMESTAMP")

# [v2 | P1] Validação de duplicidades internas dos lotes ANTES do MERGE (fail-fast).
usgs_dup = usgs_bronze.groupBy("_source_file", "monitoring_location_number").count().filter("count > 1").count()
weather_dup = weather_bronze.groupBy("_source_file", "monitoring_location_number").count().filter("count > 1").count()
if usgs_dup or weather_dup:
    raise ValueError(f"Duplicatas internas de lote detectadas: usgs={usgs_dup}, weather={weather_dup}")

# [v2 | P1] Carga idempotente da Bronze via MERGE insert-only por (_source_file, chave natural).
# Granularidade respeitada por fonte:
#  - usgs_monitoring_locations: 1 linha por localidade de monitoramento por lote -> chave (_source_file, monitoring_location_number)
#  - open_meteo_forecasts: 1 linha por localidade por lote (previsões horárias ANINHADAS em weather_response) -> mesma chave;
#    se a Bronze um dia achatasse a granularidade horária, a chave deveria incluir o horário de previsão.
#  - Reprocessar um arquivo já ingerido: todas as linhas encontram correspondência -> nenhuma inserção.
#  - Arquivo novo (nova extração): `_source_file` inexistente na tabela -> todas as linhas entram como lote novo.
#  - Sem cláusula whenMatched: linhas já existentes permanecem intactas (histórico preservado, sem update).
#  - Primeira criação da tabela mantém o comportamento original (saveAsTable).
def load_bronze_idempotent(df, target, key_cols):
    if not spark.catalog.tableExists(target):
        df.write.format("delta").mode("overwrite").saveAsTable(target)
    else:
        condition = " AND ".join([f"t.`{c}` = s.`{c}`" for c in key_cols])
        (DeltaTable.forName(spark, target).alias("t")
         .merge(df.alias("s"), condition)
         .whenNotMatchedInsertAll()
         .execute())

load_bronze_idempotent(usgs_bronze, f"{cat}.bronze.usgs_monitoring_locations",
                       ["_source_file", "monitoring_location_number"])
load_bronze_idempotent(weather_bronze, f"{cat}.bronze.open_meteo_forecasts",
                       ["_source_file", "monitoring_location_number"])

# Evidência de execução: contagem por lote (_source_file) antes de considerar concluído.
display(spark.table(f"{cat}.bronze.usgs_monitoring_locations").groupBy("_source_file").count().orderBy("_source_file"))
display(spark.table(f"{cat}.bronze.open_meteo_forecasts").groupBy("_source_file").count().orderBy("_source_file"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusão (v2)
# MAGIC Validar contagem por `_source_file`, schema e metadados.
# MAGIC A Bronze agora é idempotente: reprocessar o mesmo arquivo não gera duplicatas (MERGE insert-only);
# MAGIC novas extrações entram como lotes independentes e ficam rastreáveis por `_source_file` + `_extracted_at`.
# MAGIC As duplicatas históricas da execução anterior (10 linhas / 5 entidades) permanecem preservadas por decisão
# MAGIC (restrição de não exclusão); a limpeza delas é tratada em etapa futura, com aprovação específica.
