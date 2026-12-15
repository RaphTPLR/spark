import argparse
import json
import os
import time
from datetime import date, timedelta

import requests
from kafka import KafkaProducer


BROKER = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")


def location(city, country):
    response = requests.get(
        "https://geocoding-api.open-meteo.com/v1/search",
        params={"name": city, "count": 100, "language": "en"},
        timeout=20,
    )
    response.raise_for_status()
    matches = response.json().get("results", [])
    match = next(
        (item for item in matches if item["name"].casefold() == city.casefold()
         and item.get("country", "").casefold() == country.casefold()),
        None,
    )
    if match is None:
        raise ValueError(f"Ville introuvable : {city}, {country}")
    return match["latitude"], match["longitude"], match["name"], match["country"]


def current(latitude, longitude, city, country):
    response = requests.get(
        "https://api.open-meteo.com/v1/forecast",
        params={"latitude": latitude, "longitude": longitude,
                "current": "temperature_2m,wind_speed_10m,weather_code",
                "wind_speed_unit": "ms", "timezone": "UTC"},
        timeout=20,
    )
    response.raise_for_status()
    data = response.json()["current"]
    return {"event_time": data["time"] + "Z", "city": city, "country": country,
            "latitude": latitude, "longitude": longitude,
            "temperature": data["temperature_2m"], "windspeed": data["wind_speed_10m"],
            "weather_code": data["weather_code"]}


def history(latitude, longitude, city, country, years):
    end = date.today() - timedelta(days=6)
    try:
        start = end.replace(year=end.year - years)
    except ValueError:
        start = end.replace(year=end.year - years, day=28)
    response = requests.get(
        "https://archive-api.open-meteo.com/v1/archive",
        params={"latitude": latitude, "longitude": longitude,
                "start_date": start.isoformat(), "end_date": end.isoformat(),
                "daily": "temperature_2m_mean,temperature_2m_max,temperature_2m_min,"
                         "wind_speed_10m_mean,wind_gusts_10m_max,precipitation_sum,weather_code",
                "wind_speed_unit": "ms", "timezone": "UTC"},
        timeout=120,
    )
    response.raise_for_status()
    daily = response.json()["daily"]
    for index, day in enumerate(daily["time"]):
        yield {"event_time": day + "T12:00:00Z", "city": city, "country": country,
               "temperature": daily["temperature_2m_mean"][index],
               "temperature_max": daily["temperature_2m_max"][index],
               "temperature_min": daily["temperature_2m_min"][index],
               "windspeed": daily["wind_speed_10m_mean"][index],
               "wind_gust": daily["wind_gusts_10m_max"][index],
               "precipitation": daily["precipitation_sum"][index],
               "weather_code": daily["weather_code"][index]}


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="mode", required=True)
    sub.add_parser("hello")
    now = sub.add_parser("current")
    now.add_argument("--latitude", type=float)
    now.add_argument("--longitude", type=float)
    now.add_argument("--city")
    now.add_argument("--country")
    now.add_argument("--interval", type=int, default=60)
    past = sub.add_parser("history")
    past.add_argument("city")
    past.add_argument("country")
    past.add_argument("--years", type=int, default=10)
    args = parser.parse_args()
    producer = KafkaProducer(bootstrap_servers=BROKER,
                             value_serializer=lambda value: json.dumps(value).encode("utf-8"))
    try:
        if args.mode == "hello":
            producer.send("weather_stream", {"msg": "Hello Kafka"}).get(timeout=20)
            print("Hello Kafka")
        elif args.mode == "current":
            if args.city and args.country:
                lat, lon, city, country = location(args.city, args.country)
            elif args.latitude is not None and args.longitude is not None:
                lat, lon, city, country = args.latitude, args.longitude, args.city or "", args.country or ""
            else:
                parser.error("Indiquer --latitude et --longitude ou --city et --country")
            while True:
                message = current(lat, lon, city, country)
                producer.send("weather_stream", message).get(timeout=20)
                print(json.dumps(message), flush=True)
                time.sleep(args.interval)
        else:
            lat, lon, city, country = location(args.city, args.country)
            count = 0
            for message in history(lat, lon, city, country, args.years):
                producer.send("weather_history_raw", message).get(timeout=20)
                count += 1
            print(f"{count} jours envoyés dans weather_history_raw")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
