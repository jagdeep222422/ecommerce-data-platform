"""Fetch current weather data for the configured cities.

Weather is optional enrichment. Missing credentials or API failures are reported;
the ingestion job never labels generated sample values as live weather.
"""
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import requests

logger = logging.getLogger(__name__)
BASE_URL = "https://api.openweathermap.org/data/2.5/weather"
OUTPUT_DIR = Path(os.getenv("WEATHER_OUTPUT_DIR", "data/bronze/weather"))
API_KEY = os.getenv("OPENWEATHER_API_KEY")
CITIES = [
    {"name": "New York", "country": "US"},
    {"name": "London", "country": "GB"},
    {"name": "Mumbai", "country": "IN"},
    {"name": "Tokyo", "country": "JP"},
]


def fetch_current_weather(city: str, country: str, api_key: str = None) -> dict:
    """Fetch and flatten one current-weather response."""
    key = api_key or API_KEY
    if not key:
        raise RuntimeError("OPENWEATHER_API_KEY is not set; weather ingestion is optional.")
    response = requests.get(
        BASE_URL,
        params={"q": f"{city},{country}", "appid": key, "units": "metric"},
        timeout=15,
    )
    response.raise_for_status()
    data = response.json()
    observed_at = datetime.fromtimestamp(data["dt"], tz=timezone.utc).isoformat()
    return {
        "city": city,
        "country": country,
        "temperature_c": data["main"]["temp"],
        "feels_like_c": data["main"]["feels_like"],
        "humidity_pct": data["main"]["humidity"],
        "weather_condition": data["weather"][0]["main"],
        "weather_description": data["weather"][0]["description"],
        "wind_speed_mps": data.get("wind", {}).get("speed"),
        "visibility_m": data.get("visibility"),
        "recorded_at": observed_at,
        "_ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
        "_source": "openweathermap.org",
    }


def ingest_weather_all_cities() -> dict:
    """Ingest live weather records; return partial status when a city fails."""
    if not API_KEY:
        logger.info("Weather ingestion skipped: OPENWEATHER_API_KEY is not configured.")
        return {"status": "skipped", "cities_ingested": 0, "errors": [],
                "reason": "OPENWEATHER_API_KEY is not configured"}

    records, errors = [], []
    for city in CITIES:
        try:
            records.append(fetch_current_weather(city["name"], city["country"]))
        except (requests.RequestException, KeyError, ValueError) as exc:
            logger.warning("Weather request failed for %s: %s", city["name"], exc)
            errors.append({"city": city["name"], "error": str(exc)})

    if records:
        run_date = datetime.now().strftime("%Y-%m-%d")
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_dir = OUTPUT_DIR / run_date
        output_dir.mkdir(parents=True, exist_ok=True)
        output_path = output_dir / f"weather_{timestamp}.json"
        output_path.write_text(json.dumps(records, indent=2), encoding="utf-8")
    else:
        output_path = None

    status = "success" if records and not errors else "partial" if records else "failed"
    return {
        "status": status,
        "cities_ingested": len(records),
        "errors": errors,
        "output_path": str(output_path) if output_path else None,
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    result = ingest_weather_all_cities()
    print(json.dumps(result, indent=2))
    if result["status"] == "failed":
        raise SystemExit("Weather ingestion failed for every configured city.")
