import json
from datetime import datetime, timezone
from pathlib import PurePosixPath
from .api_client import ApiClient
from .usgs_client import fetch_locations
from .open_meteo_client import fetch_forecast


def run_ingestion(landing: str, run_date: str, max_locations: int = 5, page_size: int = 1000):
    """Sincronizado com o notebook 01_api_ingestion (v3) em 2026-12-29.

    Diferenças em relação à versão anterior deste módulo:
    - Nome do arquivo por lote com sufixo batch_id único: reexecuções no mesmo
      dia NÃO sobrescrevem envelopes anteriores (corrige a causa da P1).
    - Envelope agora inclui batch_id, além de extracted_at_utc e records.
    - O mesmo batch_id pareia os arquivos USGS e Open-Meteo da execução.
    - Retorno inclui os caminhos gravados e o batch_id (rastreabilidade).
    Robustez (v3): extrair antes de persistir — os dois envelopes só são
    gravados após AMBAS as fontes responderem; falha em uma API não deixa
    lote parcial na Landing. Validação da série horária da Open-Meteo.
    Seleção determinística de estações ST e parâmetros das APIs inalterados.
    """
    client = ApiClient()
    rows = fetch_locations(client, page_size=page_size, max_records=5000)
    chosen = []
    coords = set()
    for r in rows:
        typ = str(r.get("site_type_code") or r.get("site_type") or "").upper()
        key = r.get("monitoring_location_number") or r.get("id")
        lat, lon = r.get("latitude"), r.get("longitude")
        if typ != "ST" or key is None or lat is None or lon is None:
            continue
        coord = (round(float(lat), 6), round(float(lon), 6))
        if coord in coords:
            continue
        coords.add(coord)
        chosen.append(r)
    chosen = sorted(chosen, key=lambda x: str(x.get("monitoring_location_number") or x.get("id")))[:max_locations]
    if not chosen:
        raise RuntimeError("Nenhuma estação ST com coordenadas válidas foi encontrada.")

    # [v2 | P2] batch_id único por execução: timestamp UTC com microssegundos no
    # nome do arquivo; o overwrite=True permanece apenas para idempotência de
    # retentativas da própria execução (nome nunca colide entre execuções).
    batch_ts = datetime.now(timezone.utc)
    stamp = batch_ts.isoformat()
    batch_id = batch_ts.strftime("%Y%m%dT%H%M%S%fZ")

    # [v3 | robustez] extrair antes de persistir: se a Open-Meteo falhar (após
    # retentativas), a exceção interrompe antes de qualquer gravação — nenhum
    # lote parcial USGS fica na Landing.
    usgs_dir = str(PurePosixPath(landing) / "usgs" / f"ingestion_date={run_date}")
    weather_dir = str(PurePosixPath(landing) / "open_meteo" / f"ingestion_date={run_date}")
    dbutils.fs.mkdirs(usgs_dir)
    dbutils.fs.mkdirs(weather_dir)
    usgs_path = f"{usgs_dir}/monitoring_locations_{batch_id}.json"
    weather_path = f"{weather_dir}/weather_forecasts_{batch_id}.json"

    weather = []
    for r in chosen:
        locid = r.get("monitoring_location_number") or r.get("id")
        payload = fetch_forecast(client, float(r["latitude"]), float(r["longitude"]), 1)
        if not isinstance(payload, dict) or not (payload.get("hourly") or {}).get("time"):
            raise ValueError(f"Resposta Open-Meteo sem série horária para {locid}.")
        weather.append({
            "monitoring_location_number": locid,
            "monitoring_location_name": r.get("monitoring_location_name") or r.get("name"),
            "state_name": r.get("state_name"),
            "latitude": r["latitude"],
            "longitude": r["longitude"],
            "weather_response": payload,
        })
    # [v2 | P2] persistência dos DOIS envelopes pareados pelo mesmo batch_id,
    # somente após ambas as fontes responderem (nada parcial é gravado).
    dbutils.fs.put(usgs_path, json.dumps({"extracted_at_utc": stamp, "batch_id": batch_id, "records": chosen}, ensure_ascii=False), True)
    dbutils.fs.put(weather_path, json.dumps({"extracted_at_utc": stamp, "batch_id": batch_id, "records": weather}, ensure_ascii=False), True)
    return {
        "usgs_locations": len(chosen),
        "weather_locations": len(weather),
        "usgs_file": usgs_path,
        "weather_file": weather_path,
        "batch_id": batch_id,
    }
