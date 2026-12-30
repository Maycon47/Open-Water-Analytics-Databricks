# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 | Silver Transformation
# MAGIC **Objetivo:** padronizar, tipar, validar e aplicar carga incremental idempotente.
# MAGIC **Estratégia:** converter estruturas meteorológicas aninhadas em linhas horárias e usar MERGE por chaves naturais.
# MAGIC **Resultado esperado:** tabelas Silver Delta sem duplicatas por chave.

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable
cat = "open_water_analytics"

# COMMAND ----------

# Dimensão de localidades: tipos, textos, coordenadas e chave.
# [v2 | P9] Deduplicação DETERMINÍSTICA por location_id: prevalece o registro do lote mais
# recente (_ingestion_ts DESC, _source_file DESC como desempate estável). O dropDuplicates
# anterior não garante qual linha sobrevive (ordem de varredura arbitrária no Spark), o que
# poderia alterar _source_file/_ingestion_ts entre reexecuções e quebrar a idempotência.
from pyspark.sql import Window
usgs = spark.table(f"{cat}.bronze.usgs_monitoring_locations")
locations = (usgs.select(
    F.col("monitoring_location_number").cast("string").alias("location_id"),
    F.trim(F.col("monitoring_location_name")).alias("location_name"),
    F.upper(F.trim(F.col("state_name"))).alias("state_name"),
    F.upper(F.trim(F.col("site_type_code"))).alias("site_type_code"),
    F.col("latitude").cast("double").alias("latitude"),
    F.col("longitude").cast("double").alias("longitude"),
    "_ingestion_ts", "_source_file")
    .filter("location_id IS NOT NULL")
    .filter(F.col("latitude").between(-90,90) & F.col("longitude").between(-180,180)))
_loc_rank = Window.partitionBy("location_id").orderBy(F.col("_ingestion_ts").desc(), F.col("_source_file").desc())
locations = (locations.withColumn("_rn", F.row_number().over(_loc_rank))
             .filter(F.col("_rn") == 1).drop("_rn"))

# COMMAND ----------

# Explode arrays Open-Meteo: uma linha por localidade e horário UTC.
# [v2 | P9] Deduplicação DETERMINÍSTICA por (location_id, forecast_time_utc): prevalece o
# snapshot horário do lote mais recente (_ingestion_ts DESC, _source_file DESC). Substitui o
# dropDuplicates (não determinístico) para garantir que reexecuções produzam exatamente os
# mesmos valores — requisito de idempotência do MERGE upsert desta camada.
from pyspark.sql import Window
raw = spark.table(f"{cat}.bronze.open_meteo_forecasts")
base = raw.select(
    F.col("monitoring_location_number").cast("string").alias("location_id"),
    F.col("weather_response.hourly.time").alias("times"),
    F.col("weather_response.hourly.temperature_2m").alias("temps"),
    F.col("weather_response.hourly.relative_humidity_2m").alias("humidity"),
    F.col("weather_response.hourly.precipitation").alias("precip"),
    F.col("weather_response.hourly.wind_speed_10m").alias("wind"),
    "_ingestion_ts", "_source_file")
exploded = base.select("*", F.posexplode("times").alias("idx","time_text"))
weather = exploded.select(
    "location_id",
    F.to_timestamp("time_text").alias("forecast_time_utc"),
    F.element_at("temps", F.col("idx")+1).cast("double").alias("temperature_2m"),
    F.element_at("humidity", F.col("idx")+1).cast("double").alias("relative_humidity_2m"),
    F.element_at("precip", F.col("idx")+1).cast("double").alias("precipitation_mm"),
    F.element_at("wind", F.col("idx")+1).cast("double").alias("wind_speed_10m"),
    "_ingestion_ts","_source_file")
_fact_rank = Window.partitionBy("location_id","forecast_time_utc").orderBy(F.col("_ingestion_ts").desc(), F.col("_source_file").desc())
weather = (weather.withColumn("_rn", F.row_number().over(_fact_rank))
           .filter(F.col("_rn") == 1).drop("_rn"))

# COMMAND ----------

# Regras mínimas de qualidade: chave obrigatória, coordenadas válidas e unicidade.
location_errors = locations.filter("location_id IS NULL OR latitude IS NULL OR longitude IS NULL").count()
weather_errors = weather.filter("location_id IS NULL OR forecast_time_utc IS NULL").count()
duplicate_weather = weather.groupBy("location_id","forecast_time_utc").count().filter("count > 1").count()
if locations.count() == 0 or location_errors or weather.count() == 0 or weather_errors or duplicate_weather:
    raise ValueError(f"Falha de qualidade: locations={location_errors}, weather={weather_errors}, duplicate_weather={duplicate_weather}")

# COMMAND ----------

def merge_table(source, target, keys):
    if not spark.catalog.tableExists(target):
        source.write.format("delta").mode("overwrite").saveAsTable(target)
    else:
        condition = " AND ".join([f"t.`{k}` = s.`{k}`" for k in keys])
        (DeltaTable.forName(spark,target).alias("t")
         .merge(source.alias("s"),condition)
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())

merge_table(locations,f"{cat}.silver.dim_monitoring_location",["location_id"])
merge_table(weather,f"{cat}.silver.fact_weather_forecast",["location_id","forecast_time_utc"])
display(spark.table(f"{cat}.silver.dim_monitoring_location"))
display(spark.table(f"{cat}.silver.fact_weather_forecast"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusão
# MAGIC Reexecute e compare as contagens/chaves para demonstrar idempotência. Registre os resultados observados.
