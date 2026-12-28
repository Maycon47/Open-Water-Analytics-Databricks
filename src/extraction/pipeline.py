import json
from datetime import datetime,timezone
from pathlib import PurePosixPath
from .api_client import ApiClient
from .usgs_client import fetch_locations
from .open_meteo_client import fetch_forecast

def run_ingestion(landing: str, run_date: str, max_locations: int=5, page_size: int=1000):
    client=ApiClient()
    rows=fetch_locations(client,page_size=page_size,max_records=5000)
    chosen=[]; coords=set()
    for r in rows:
        typ=str(r.get("site_type_code") or r.get("site_type") or "").upper()
        key=r.get("monitoring_location_number") or r.get("id")
        lat,lon=r.get("latitude"),r.get("longitude")
        if typ!="ST" or key is None or lat is None or lon is None: continue
        coord=(round(float(lat),6),round(float(lon),6))
        if coord in coords: continue
        coords.add(coord); chosen.append(r)
    chosen=sorted(chosen,key=lambda x:str(x.get("monitoring_location_number") or x.get("id")))[:max_locations]
    if not chosen: raise RuntimeError("Nenhuma localidade ST válida encontrada.")
    stamp=datetime.now(timezone.utc).isoformat()
    usgs_path=str(PurePosixPath(landing)/"usgs"/f"ingestion_date={run_date}"/"monitoring_locations.json")
    dbutils.fs.mkdirs(str(PurePosixPath(usgs_path).parent))
    dbutils.fs.put(usgs_path,json.dumps({"extracted_at_utc":stamp,"records":chosen}),True)
    weather=[]
    for r in chosen:
        locid=r.get("monitoring_location_number") or r.get("id")
        payload=fetch_forecast(client,float(r["latitude"]),float(r["longitude"]),1)
        weather.append({"monitoring_location_number":locid,
          "monitoring_location_name":r.get("monitoring_location_name") or r.get("name"),
          "state_name":r.get("state_name"),"latitude":r["latitude"],"longitude":r["longitude"],
          "weather_response":payload})
    wpath=str(PurePosixPath(landing)/"open_meteo"/f"ingestion_date={run_date}"/"weather_forecasts.json")
    dbutils.fs.mkdirs(str(PurePosixPath(wpath).parent))
    dbutils.fs.put(wpath,json.dumps({"extracted_at_utc":stamp,"records":weather}),True)
    return {"usgs_locations":len(chosen),"weather_locations":len(weather)}
