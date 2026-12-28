from typing import Any
from .api_client import ApiClient

URL = "https://api.waterdata.usgs.gov/ogcapi/v0/collections/monitoring-locations/items"

def fetch_locations(client: ApiClient, page_size: int = 1000, max_records: int = 5000) -> list[dict[str,Any]]:
    """Lê feições GeoJSON, seguindo rel=next; fallback por offset quando necessário."""
    result, url, params = [], URL, {"limit": min(page_size,max_records)}
    while url and len(result) < max_records:
        payload = client.get_json(url, params)
        params = None
        features = payload.get("features",[])
        for f in features:
            p, g = f.get("properties") or {}, f.get("geometry") or {}
            c = g.get("coordinates") or []
            result.append({**p,"longitude":c[0] if len(c)>1 else None,
                           "latitude":c[1] if len(c)>1 else None})
            if len(result) >= max_records: break
        nxt = next((x.get("href") for x in payload.get("links",[]) if x.get("rel")=="next"),None)
        if nxt: url=nxt
        elif len(features) >= page_size and len(result)<max_records:
            url=URL; params={"limit":min(page_size,max_records-len(result)),"offset":len(result)}
        else: url=None
    return result
