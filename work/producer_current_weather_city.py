import sys
import time
import json
import requests
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC = "weather_stream"

def geocode_city(city: str, country: str | None = None):
    """
    Utilise l'API de geocoding Open-Meteo pour trouver lat/lon d'une ville.
    """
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

def get_current_weather(lat: float, lon: float):
    """
    Appelle l'API météo Open-Meteo pour récupérer la météo actuelle.
    """
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        "current_weather": "true"
    }
    resp = requests.get(url, params=params, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    cw = data.get("current_weather")
    if not cw:
        raise ValueError("Pas de champ 'current_weather' dans la réponse")

    return {
        "temperature": cw["temperature"],
        "windspeed": cw["windspeed"],
        "winddirection": cw["winddirection"],
        "event_time": cw["time"]  # ex: 2025-11-27T17:45
    }

def main():
    if len(sys.argv) < 4:
        print("Usage: python producer_current_weather_city.py <city> <country> <nb_messages>")
        sys.exit(1)

    city_arg = sys.argv[1]
    country_arg = sys.argv[2]
    nb = int(sys.argv[3])

    print(f"Geocoding {city_arg}, {country_arg} ...")
    lat, lon, country_resolved, city_resolved = geocode_city(city_arg, country_arg)
    print(f"Résolu: {city_resolved}, {country_resolved} -> lat={lat}, lon={lon}")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    for i in range(nb):
        weather = get_current_weather(lat, lon)
        message = {
            "city": city_resolved,
            "country": country_resolved,
            "latitude": lat,
            "longitude": lon,
            **weather
        }
        print("Sending:", message)
        producer.send(TOPIC, message)
        producer.flush()
        time.sleep(1)

if __name__ == "__main__":
    main()
