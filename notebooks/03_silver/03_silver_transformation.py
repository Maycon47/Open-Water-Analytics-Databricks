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
    .filter(F.col("latitude").between(-90,90) & F.col("longitude").between(-180,180))
    .dropDuplicates(["location_id"]))

# COMMAND ----------

# Explode arrays Open-Meteo: uma linha por localidade e horário UTC.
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
    "_ingestion_ts","_source_file"
).dropDuplicates(["location_id","forecast_time_utc"])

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
