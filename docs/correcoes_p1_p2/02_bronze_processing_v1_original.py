# Databricks notebook source
# MAGIC %md
# MAGIC # 02 | Bronze Processing
# MAGIC **Objetivo:** converter os JSONs de Landing em tabelas Delta gerenciadas.
# MAGIC **Estratégia:** explodir o array `records`, preservar os atributos de origem e acrescentar metadados de auditoria.
# MAGIC **Resultado esperado:** duas tabelas Bronze com `_ingestion_ts` e `_source_file`.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F
dbutils.widgets.text("run_date", datetime.now(timezone.utc).strftime("%Y-%m-%d"))
run_date = dbutils.widgets.get("run_date")
landing = "/Volumes/open_water_analytics/bronze/landing"

# COMMAND ----------

def read_landing(path):
    envelope = spark.read.option("multiLine", True).json(path)
    return (envelope.select(F.explode("records").alias("record"))
            .select("record.*")
            .withColumn("_ingestion_ts", F.current_timestamp())
            .withColumn("_source_file", F.lit(path)))

usgs_path = f"{landing}/usgs/ingestion_date={run_date}/monitoring_locations.json"
weather_path = f"{landing}/open_meteo/ingestion_date={run_date}/weather_forecasts.json"
usgs_bronze = read_landing(usgs_path)
weather_bronze = read_landing(weather_path)

# COMMAND ----------

(usgs_bronze.write.format("delta").mode("append")
 .saveAsTable("open_water_analytics.bronze.usgs_monitoring_locations"))
(weather_bronze.write.format("delta").mode("append")
 .saveAsTable("open_water_analytics.bronze.open_meteo_forecasts"))

display(usgs_bronze.limit(10))
display(weather_bronze.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusão
# MAGIC Validar contagem, schema e metadados. Bronze usa append; reprocessamentos podem gerar cópias que serão tratadas na Silver.
