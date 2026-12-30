# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 | API Ingestion (v2 — correção P2)
# MAGIC **Objetivo:** consumir localidades USGS e previsões horárias Open-Meteo.
# MAGIC **Estratégia:** requisições HTTPS resilientes, seleção determinística de cinco estações ST com coordenadas distintas e persistência dos JSONs no Volume.
# MAGIC **Resultado esperado:** arquivos JSON de USGS e Open-Meteo organizados por data, **um arquivo único por execução** (sem sobrescrita).
# MAGIC
# MAGIC **Nota de domínio:** USGS fornece cadastro de localidades de monitoramento; Open-Meteo fornece previsão meteorológica. Não são medições de qualidade da água.
# MAGIC
# MAGIC **v2 | P2:** cada execução gera um `batch_id` único (timestamp UTC de alta resolução) embutido no nome do arquivo. Reexecuções no mesmo dia preservam os envelopes anteriores como lotes independentes. Widgets e contrato do job permanecem inalterados.

# COMMAND ----------

import json, time, random
from datetime import datetime, timezone
from pathlib import PurePosixPath
import requests

dbutils.widgets.text("run_date", datetime.now(timezone.utc).strftime("%Y-%m-%d"))
dbutils.widgets.text("max_locations", "5")
dbutils.widgets.text("page_size", "1000")
run_date = dbutils.widgets.get("run_date")
max_locations = int(dbutils.widgets.get("max_locations"))
page_size = int(dbutils.widgets.get("page_size"))
LANDING = "/Volumes/open_water_analytics/bronze/landing"

# COMMAND ----------

# Cliente HTTP com timeout, espera mínima e retentativas para falhas transitórias.
session = requests.Session()
session.headers.update({"User-Agent": "OpenWaterAnalytics/1.0"})
def get_json(url, params=None, retries=4, timeout=30):
    for attempt in range(retries + 1):
        try:
            response = session.get(url, params=params, timeout=timeout)
            if response.status_code in (429, 500, 502, 503, 504):
                if attempt == retries:
                    response.raise_for_status()
                retry_after = response.headers.get("Retry-After")
                wait = float(retry_after) if retry_after and retry_after.isdigit() else min(2 ** attempt, 30)
                time.sleep(wait + random.random() / 4)
                continue
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                raise ValueError("A API não retornou um objeto JSON.")
            time.sleep(1)
            return payload
        except (requests.Timeout, requests.ConnectionError):
            if attempt == retries:
                raise
            time.sleep(min(2 ** attempt, 30) + random.random() / 4)

# COMMAND ----------

# USGS OGC API: percorre rel=next e usa offset como fallback.
USGS_URL = "https://api.waterdata.usgs.gov/ogcapi/v0/collections/monitoring-locations/items"
raw_locations, next_url = [], USGS_URL
params = {"limit": page_size}
while next_url and len(raw_locations) < 5000:
    page = get_json(next_url, params)
    params = None
    features = page.get("features", [])
    for feature in features:
        props = feature.get("properties") or {}
        geometry = feature.get("geometry") or {}
        coords = geometry.get("coordinates") or []
        raw_locations.append({
            **props,
            "longitude": coords[0] if len(coords) > 1 else None,
            "latitude": coords[1] if len(coords) > 1 else None
        })
        if len(raw_locations) >= 5000:
            break
    next_link = next((x.get("href") for x in page.get("links", []) if x.get("rel") == "next"), None)
    if next_link:
        next_url = next_link
    elif len(features) >= page_size and len(raw_locations) < 5000:
        next_url = USGS_URL
        params = {"limit": min(page_size, 5000-len(raw_locations)), "offset": len(raw_locations)}
    else:
        next_url = None

# COMMAND ----------

# Seleciona estações ST, coordenadas válidas e distintas, com ordenação estável.
selected, seen = [], set()
for row in raw_locations:
    site_type = str(row.get("site_type_code") or row.get("site_type") or "").upper()
    location_id = row.get("monitoring_location_number") or row.get("id")
    lat, lon = row.get("latitude"), row.get("longitude")
    if site_type != "ST" or location_id is None or lat is None or lon is None:
        continue
    coord = (round(float(lat), 6), round(float(lon), 6))
    if coord in seen:
        continue
    seen.add(coord)
    selected.append(row)
selected.sort(key=lambda x: str(x.get("monitoring_location_number") or x.get("id")))
selected = selected[:max_locations]
if not selected:
    raise RuntimeError("Nenhuma estação ST com coordenadas válidas foi encontrada.")

# COMMAND ----------

# Identidade do lote (batch_id) e diretórios — NADA é gravado nesta célula.
# [v2 | P2] batch_id único por execução: o nome do arquivo carrega o timestamp UTC com
# microssegundos, portanto reexecuções no mesmo dia NÃO sobrescrevem envelopes anteriores.
# [v3 | robustez] extrair antes de persistir: os dois envelopes só são gravados na célula
# seguinte, DEPOIS que AMBAS as fontes responderem — uma falha na Open-Meteo (mesmo após
# retries) não deixa um lote USGS órfão na Landing nem declara ingestão parcial como completa.
# O overwrite=True permanece apenas para tornar a própria execução idempotente em retentativas.
batch_ts = datetime.now(timezone.utc)
stamp = batch_ts.isoformat()
batch_id = batch_ts.strftime("%Y%m%dT%H%M%S%fZ")
usgs_dir = f"{LANDING}/usgs/ingestion_date={run_date}"
weather_dir = f"{LANDING}/open_meteo/ingestion_date={run_date}"
dbutils.fs.mkdirs(usgs_dir)
dbutils.fs.mkdirs(weather_dir)
usgs_path = f"{usgs_dir}/monitoring_locations_{batch_id}.json"
weather_path = f"{weather_dir}/weather_forecasts_{batch_id}.json"

# COMMAND ----------

# Open-Meteo Forecast: timezone UTC e variáveis horárias.
# [v3 | robustez] extrair antes de persistir: se QUALQUER requisição falhar (após
# retentativas), a exceção interrompe esta célula antes de qualquer gravação em disco.
weather_records = []
for loc in selected:
    location_id = loc.get("monitoring_location_number") or loc.get("id")
    payload = get_json("https://api.open-meteo.com/v1/forecast", {
        "latitude": float(loc["latitude"]),
        "longitude": float(loc["longitude"]),
        "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
        "forecast_days": 1,
        "timezone": "UTC"
    })
    if not isinstance(payload, dict) or not (payload.get("hourly") or {}).get("time"):
        raise ValueError(f"Resposta Open-Meteo sem série horária para {location_id}.")
    weather_records.append({
        "monitoring_location_number": location_id,
        "monitoring_location_name": loc.get("monitoring_location_name") or loc.get("name"),
        "state_name": loc.get("state_name"),
        "latitude": float(loc["latitude"]),
        "longitude": float(loc["longitude"]),
        "weather_response": payload
    })

# [v2 | P2] persistência dos DOIS envelopes pareados pelo mesmo batch_id, somente
# após ambas as fontes responderem com sucesso (nada parcial é gravado).
dbutils.fs.put(usgs_path, json.dumps({"extracted_at_utc": stamp, "batch_id": batch_id, "records": selected}, ensure_ascii=False), True)
dbutils.fs.put(weather_path, json.dumps({"extracted_at_utc": stamp, "batch_id": batch_id, "records": weather_records}, ensure_ascii=False), True)

print({"usgs_locations": len(selected), "weather_locations": len(weather_records),
       "usgs_file": usgs_path, "weather_file": weather_path, "batch_id": batch_id})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusão (v2)
# MAGIC Confirme os dois arquivos no Volume e registre as contagens e o `batch_id` retornados.
# MAGIC Cada execução produz um par de arquivos novo (`*_<batch_id>.json`); nenhuma sobrescrita de lotes anteriores.
# MAGIC O notebook 02 (v2) consome o diretório do dia e ignora arquivos já carregados na Bronze.
