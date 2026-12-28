# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 | Gold Analytics
# MAGIC **Objetivo:** criar modelo analítico dimensional para consumo.
# MAGIC **Perguntas:** (1) temperatura média prevista por localidade/dia; (2) precipitação acumulada;
# MAGIC (3) quantidade de horas com precipitação; (4) comparação de umidade e vento entre localidades.
# MAGIC **Resultado esperado:** dimensão, fato horária e agregado diário em Delta.

# COMMAND ----------

from pyspark.sql import functions as F
cat = "open_water_analytics"
locations = spark.table(f"{cat}.silver.dim_monitoring_location")
weather = spark.table(f"{cat}.silver.fact_weather_forecast")

# COMMAND ----------

dim = locations.select("location_id","location_name","state_name","site_type_code","latitude","longitude").dropDuplicates(["location_id"])
fact = (weather.join(dim.select("location_id"),"location_id","inner")
        .withColumn("forecast_date",F.to_date("forecast_time_utc")))
daily = fact.groupBy("location_id","forecast_date").agg(
    F.avg("temperature_2m").alias("avg_temperature_c"),
    F.avg("relative_humidity_2m").alias("avg_relative_humidity_pct"),
    F.sum("precipitation_mm").alias("total_precipitation_mm"),
    F.avg("wind_speed_10m").alias("avg_wind_speed_kmh"),
    F.sum(F.when(F.col("precipitation_mm")>0,1).otherwise(0)).alias("hours_with_precipitation"))

# COMMAND ----------

for df, name in [(dim,"dim_location"),(fact,"fact_weather_forecast"),(daily,"agg_weather_daily")]:
    (df.write.format("delta").mode("overwrite").option("overwriteSchema","true")
     .saveAsTable(f"{cat}.gold.{name}"))
display(spark.table(f"{cat}.gold.agg_weather_daily").orderBy("forecast_date","location_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusão
# MAGIC As métricas representam previsão meteorológica. Não representam medição histórica nem qualidade/potabilidade da água.
