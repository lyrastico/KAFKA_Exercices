import sys
import time
import json
import requests
from kafka import KafkaProducer

URL="https://api.open-meteo.com/v1/forecast"

def fetch(lat, lon):
    params={"latitude":lat,"longitude":lon,"current_weather":True}
    r=requests.get(URL, params=params)
    r.raise_for_status()
    return r.json().get("current_weather")

def main():
    if len(sys.argv)<3:
        print("Usage: python producer_current_weather.py <lat> <lon> [interval]")
        sys.exit(1)

    lat=float(sys.argv[1]); lon=float(sys.argv[2])
    interval=float(sys.argv[3]) if len(sys.argv)>3 else 10

    prod=KafkaProducer(
        bootstrap_servers="kafka:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    while True:
        data=fetch(lat,lon)
        if data:
            msg={
                "latitude":lat,
                "longitude":lon,
                "event_time":data.get("time"),
                "temperature":data.get("temperature"),
                "windspeed":data.get("windspeed"),
                "winddirection":data.get("winddirection")
            }
            print("Sending:", msg)
            prod.send("weather_stream", msg)
            prod.flush()
        time.sleep(interval)

if __name__=="__main__":
    main()
