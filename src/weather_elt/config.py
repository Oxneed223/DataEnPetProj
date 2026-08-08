"""Конфигурация пайплайна: список городов и параметры подключения к Postgres."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class City:
    """Точка наблюдения, для которой тянем погоду."""

    name: str
    country: str
    latitude: float
    longitude: float


CITIES: tuple[City, ...] = (
    City("Kyiv", "UA", 50.4501, 30.5234),
    City("Warsaw", "PL", 52.2297, 21.0122),
    City("Berlin", "DE", 52.5200, 13.4050),
    City("Amsterdam", "NL", 52.3676, 4.9041),
    City("London", "GB", 51.5074, -0.1278),
    City("Lisbon", "PT", 38.7223, -9.1393),
)


@dataclass(frozen=True)
class PostgresConfig:
    """Параметры подключения к аналитическому хранилищу."""

    host: str = "localhost"
    port: int = 5432
    database: str = "weather"
    user: str = "weather"
    password: str = "weather"

    @classmethod
    def from_env(cls) -> PostgresConfig:
        return cls(
            host=os.getenv("PGHOST", cls.host),
            port=int(os.getenv("PGPORT", cls.port)),
            database=os.getenv("PGDATABASE", cls.database),
            user=os.getenv("PGUSER", cls.user),
            password=os.getenv("PGPASSWORD", cls.password),
        )

    @property
    def dsn(self) -> str:
        return (
            f"postgresql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )
