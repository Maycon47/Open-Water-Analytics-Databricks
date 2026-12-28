from pyspark.sql import functions as F
from delta.tables import DeltaTable

def build_locations(df):
    return (df.select(F.col("monitoring_location_number").cast("string").alias("location_id"),
      F.trim("monitoring_location_name").alias("location_name"),
      F.upper(F.trim("state_name")).alias("state_name"),
      F.upper(F.trim("site_type_code")).alias("site_type_code"),
      F.col("latitude").cast("double"),F.col("longitude").cast("double"),
      "_ingestion_ts","_source_file")
      .filter("location_id IS NOT NULL AND latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180")
      .dropDuplicates(["location_id"]))

def build_weather(df):
    # Explode das séries horárias em linhas; arrays são indexados pela posição do timestamp.
    b=df.select("monitoring_location_number","_ingestion_ts","_source_file",
      F.col("weather_response.hourly.time").alias("times"),
      F.col("weather_response.hourly.temperature_2m").alias("temp"),
      F.col("weather_response.hourly.relative_humidity_2m").alias("humidity"),
      F.col("weather_response.hourly.precipitation").alias("precip"),
      F.col("weather_response.hourly.wind_speed_10m").alias("wind"))
    e=b.select("monitoring_location_number","_ingestion_ts","_source_file",
      F.posexplode("times").alias("idx","time_utc"),"temp","humidity","precip","wind")
    return e.select(F.col("monitoring_location_number").cast("string").alias("location_id"),
      F.to_timestamp("time_utc").alias("forecast_time_utc"),
      F.element_at("temp",F.col("idx")+1).cast("double").alias("temperature_2m"),
      F.element_at("humidity",F.col("idx")+1).cast("double").alias("relative_humidity_2m"),
      F.element_at("precip",F.col("idx")+1).cast("double").alias("precipitation_mm"),
      F.element_at("wind",F.col("idx")+1).cast("double").alias("wind_speed_10m"),
      "_ingestion_ts","_source_file").dropDuplicates(["location_id","forecast_time_utc"])

def merge_delta(source,target,keys):
    if not spark.catalog.tableExists(target):
        source.write.format("delta").mode("overwrite").saveAsTable(target); return
    cond=" AND ".join([f"t.`{k}`=s.`{k}`" for k in keys])
    (DeltaTable.forName(spark,target).alias("t").merge(source.alias("s"),cond)
      .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
