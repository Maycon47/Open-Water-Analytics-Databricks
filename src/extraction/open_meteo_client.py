from .api_client import ApiClient
URL = "https://api.open-meteo.com/v1/forecast"

def fetch_forecast(client: ApiClient, latitude: float, longitude: float, forecast_days: int=1):
    return client.get_json(URL, {
        "latitude":latitude,"longitude":longitude,
        "hourly":"temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
        "forecast_days":forecast_days,"timezone":"UTC"
    })
