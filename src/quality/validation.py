from pyspark.sql import functions as F

def validate_locations(df):
    result={"rows":df.count(),"null_key":df.filter("location_id IS NULL").count(),
      "invalid_coordinates":df.filter("latitude NOT BETWEEN -90 AND 90 OR longitude NOT BETWEEN -180 AND 180").count(),
      "duplicate_keys":df.groupBy("location_id").count().filter("count>1").count()}
    if result["rows"]==0 or any(v for k,v in result.items() if k!="rows"): raise ValueError(str(result))
    return result

def validate_weather(df):
    result={"rows":df.count(),"null_key":df.filter("location_id IS NULL OR forecast_time_utc IS NULL").count(),
      "duplicate_keys":df.groupBy("location_id","forecast_time_utc").count().filter("count>1").count()}
    if result["rows"]==0 or result["null_key"] or result["duplicate_keys"]: raise ValueError(str(result))
    return result
