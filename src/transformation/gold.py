from pyspark.sql import functions as F

def build_gold(locations,weather):
    dim=locations.select("location_id","location_name","state_name","site_type_code","latitude","longitude").dropDuplicates(["location_id"])
    fact=weather.join(dim.select("location_id"),"location_id","inner").withColumn("forecast_date",F.to_date("forecast_time_utc"))
    daily=fact.groupBy("location_id","forecast_date").agg(
      F.avg("temperature_2m").alias("avg_temperature_c"),
      F.avg("relative_humidity_2m").alias("avg_relative_humidity_pct"),
      F.sum("precipitation_mm").alias("total_precipitation_mm"),
      F.avg("wind_speed_10m").alias("avg_wind_speed_kmh"),
      F.sum(F.when(F.col("precipitation_mm")>0,1).otherwise(0)).alias("hours_with_precipitation"))
    return dim,fact,daily
