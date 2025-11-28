import sys
import json
import requests
from datetime import date, timedelta
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC = "weather_history_raw"

def geocode_city(city: str, country: str | None = None):
    base_url = "https://geocoding-api.open-meteo.com/v1/search"
    params = {
        "name": city,
        "count": 1,
        "language": "en",
        "format": "json"
    }
    if country:
        params["country"] = country

    resp = requests.get(base_url, params=params, timeout=10)
    resp.raise_for_status()
    data = resp.json()

    results = data.get("results")
    if not results:
        raise ValueError(f"Aucun résultat pour city={city}, country={country}")

    r = results[0]
    return r["latitude"], r["longitude"], r.get("country", country), r.get("name", city)

def get_10y_range():
    """Renvoie (start_date_str, end_date_str) pour les 10 dernières années."""
    end = date.today()
    start = end - timedelta(days=365*10)
    return start.isoformat(), end.isoformat()

def fetch_history(lat: float, lon: float, start_date: str, end_date: str):
    """
    Appelle l'API archive pour récupérer l'historique quotidien.

    Doc : https://archive-api.open-meteo.com/v1/archive
    """
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": start_date,
        "end_date": end_date,
        "daily": [
            "temperature_2m_max",
            "temperature_2m_min",
            "windspeed_10m_max",
            "precipitation_sum"
        ],
        "timezone": "auto"
    }
    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()

def main():
    if len(sys.argv) < 3:
        print("Usage: python producer_history_weather.py <city> <country>")
        sys.exit(1)

    city_arg = sys.argv[1]
    country_arg = sys.argv[2]

    print(f"Geocoding {city_arg}, {country_arg} ...")
    lat, lon, country_resolved, city_resolved = geocode_city(city_arg, country_arg)
    print(f"Résolu: {city_resolved}, {country_resolved} -> lat={lat}, lon={lon}")

    start_date, end_date = get_10y_range()
    print(f"Téléchargement historique de {start_date} à {end_date} ...")

    history = fetch_history(lat, lon, start_date, end_date)

    # Structure typique du retour :
    # {
    #   "latitude": ...,
    #   "longitude": ...,
    #   "daily": {
    #       "time": [...],
    #       "temperature_2m_max": [...],
    #       "temperature_2m_min": [...],
    #       "windspeed_10m_max": [...],
    #       "precipitation_sum": [...]
    #   }
    # }
    daily = history.get("daily", {})
    times = daily.get("time", [])
    t_max = daily.get("temperature_2m_max", [])
    t_min = daily.get("temperature_2m_min", [])
    wind_max = daily.get("windspeed_10m_max", [])
    rain_sum = daily.get("precipitation_sum", [])

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    print(f"Envoi de {len(times)} jours dans Kafka topic '{TOPIC}' ...")

    for i in range(len(times)):
        msg = {
            "city": city_resolved,
            "country": country_resolved,
            "latitude": lat,
            "longitude": lon,
            "date": times[i],
            "temp_max": t_max[i],
            "temp_min": t_min[i],
            "wind_max": wind_max[i],
            "precipitation_sum": rain_sum[i]
        }
        producer.send(TOPIC, msg)

    producer.flush()
    print("Terminé.")

if __name__ == "__main__":
    main()

