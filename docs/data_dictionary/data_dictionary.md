# Dicionário de Dados

## Silver.dim_monitoring_location
| Coluna | Tipo | Descrição |
|---|---|---|
| location_id | string | Identificador USGS |
| location_name | string | Nome da localidade |
| state_name | string | Estado |
| site_type_code | string | Tipo de estação |
| latitude / longitude | double | Coordenadas decimais |
| _ingestion_ts | timestamp | Momento de ingestão |
| _source_file | string | Arquivo de origem |

## Silver.fact_weather_forecast
| Coluna | Tipo | Descrição |
|---|---|---|
| location_id | string | Chave da localidade |
| forecast_time_utc | timestamp | Horário previsto em UTC |
| temperature_2m | double | Temperatura prevista °C |
| relative_humidity_2m | double | Umidade prevista % |
| precipitation_mm | double | Precipitação prevista mm |
| wind_speed_10m | double | Vento previsto km/h |

## Gold
- `dim_location`: dimensão de localidade.
- `fact_weather_forecast`: granularidade localidade × hora.
- `agg_weather_daily`: localidade × dia, com médias e acumulados.
