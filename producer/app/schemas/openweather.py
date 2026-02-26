import uuid
import logging
from datetime import datetime, timezone
from typing import Optional
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)


# Nested models - mirror the OpenWeather API response structure exactly

class CoordModel(BaseModel):
    lon: float
    lat: float


class WeatherConditionModel(BaseModel):
    id: int
    main: str
    description: str
    icon: str


class MainModel(BaseModel):
    temp: float
    feels_like: float
    temp_min: float
    temp_max: float
    pressure: int
    humidity: int
    sea_level: Optional[int] = None
    grnd_level: Optional[int] = None


class WindModel(BaseModel):
    speed: float
    deg: Optional[int] = None
    gust: Optional[float] = None


class CloudsModel(BaseModel):
    all: int


class RainModel(BaseModel):
    # "1h" is not a valid Python identifier, so we alias it
    one_hour: Optional[float] = Field(None, alias="1h")

    class Config:
        populate_by_name = True


class SnowModel(BaseModel):
    one_hour: Optional[float] = Field(None, alias="1h")

    class Config:
        populate_by_name = True


class SysModel(BaseModel):
    country: str
    sunrise: Optional[int] = None
    sunset: Optional[int] = None


# Top-level model - validates the full raw dict returned by WeatherClient.fetch()

class WeatherAPIResponse(BaseModel):
    coord: CoordModel
    weather: list[WeatherConditionModel]  # array - we take index [0]
    base: str
    main: MainModel
    visibility: Optional[int] = None
    wind: WindModel
    clouds: CloudsModel
    rain: Optional[RainModel] = None
    snow: Optional[SnowModel] = None
    dt: int
    sys: SysModel
    timezone: int
    id: int
    name: str
    cod: int


# Flat message shape matching weather_raw.avsc - this is what gets published to Kafka

class WeatherRawMessage(BaseModel):
    # Producer-generated fields
    event_id: str
    fetched_at: str
    source: str

    # Location
    coord_lon: float
    coord_lat: float
    city_name: str
    city_id: int

    # Weather condition (from weather[0])
    weather_id: int
    weather_main: str
    weather_description: str
    weather_icon: str

    # Atmosphere
    base: str
    main_temp: float
    main_feels_like: float
    main_temp_min: float
    main_temp_max: float
    main_pressure: int
    main_humidity: int
    main_sea_level: Optional[int]
    main_grnd_level: Optional[int]

    # Conditions
    visibility: Optional[int]
    wind_speed: float
    wind_deg: Optional[int]
    wind_gust: Optional[float]
    clouds_all: int
    rain_1h: Optional[float]
    snow_1h: Optional[float]

    # Time
    dt: int
    timezone: int

    # System
    sys_country: str
    sys_sunrise: Optional[int]
    sys_sunset: Optional[int]

    # API status
    cod: int

    # Full original response kept for audit and replay
    raw_payload: str

    @classmethod
    def from_api_response(cls, response: WeatherAPIResponse, raw_payload: str) -> "WeatherRawMessage":
        # Takes weather[0] - current weather almost always has exactly one condition
        primary_condition = response.weather[0]
        event_id = str(uuid.uuid4())

        logger.debug(
            "Mapping API response to Kafka message",
            extra={"city": response.name, "event_id": event_id},
        )

        return cls(
            event_id=event_id,
            fetched_at=datetime.now(timezone.utc).isoformat(),
            source="openweather",

            coord_lon=response.coord.lon,
            coord_lat=response.coord.lat,
            city_name=response.name,
            city_id=response.id,

            weather_id=primary_condition.id,
            weather_main=primary_condition.main,
            weather_description=primary_condition.description,
            weather_icon=primary_condition.icon,

            base=response.base,
            main_temp=response.main.temp,
            main_feels_like=response.main.feels_like,
            main_temp_min=response.main.temp_min,
            main_temp_max=response.main.temp_max,
            main_pressure=response.main.pressure,
            main_humidity=response.main.humidity,
            main_sea_level=response.main.sea_level,
            main_grnd_level=response.main.grnd_level,

            visibility=response.visibility,
            wind_speed=response.wind.speed,
            wind_deg=response.wind.deg,
            wind_gust=response.wind.gust,
            clouds_all=response.clouds.all,
            rain_1h=response.rain.one_hour if response.rain else None,
            snow_1h=response.snow.one_hour if response.snow else None,

            dt=response.dt,
            timezone=response.timezone,

            sys_country=response.sys.country,
            sys_sunrise=response.sys.sunrise,
            sys_sunset=response.sys.sunset,

            cod=response.cod,

            raw_payload=raw_payload,
        )
