"""The board tile: its declaration passes the SDK's check, and tile_data builds a value tile."""
from __future__ import annotations

import importlib.util
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from jarvis_command_sdk.board_tiles import tile_data_to_dict

_PATH = Path(__file__).resolve().parents[1] / "commands" / "get_weather" / "command.py"
_spec = importlib.util.spec_from_file_location("meteo_command", _PATH)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


def _resp(payload: dict) -> MagicMock:
    r = MagicMock()
    r.json.return_value = payload
    r.raise_for_status.return_value = None
    return r


GEO = {"results": [{"name": "Boston", "admin1": "Massachusetts", "country_code": "US", "latitude": 42.36, "longitude": -71.06}]}
NOW = {"current": {"temperature_2m": 71.6, "weather_code": 61, "is_day": 1},
       "daily": {"temperature_2m_max": [77.8], "temperature_2m_min": [60.5]}}


@pytest.fixture
def cmd():
    with patch.object(mod, "JarvisStorage") as storage:
        storage.return_value.get_secret.return_value = None
        yield mod.OpenMeteoWeatherCommand()


def test_the_declaration_passes_the_sdk_check(cmd):
    tiles = cmd.get_board_tiles()
    assert list(tiles) == ["now", "next24"]
    assert tiles["now"].shape == "value"
    assert tiles["next24"].shape == "chart"
    assert cmd.get_tile_preview(tiles["next24"])["series"][0]["label"] == "Temperature"


def test_tile_data_for_a_named_place(cmd):
    with patch.object(mod.httpx, "get", side_effect=[_resp(GEO), _resp(NOW)]) as get:
        tile = cmd.tile_data("now", {"location": "Boston"}, MagicMock())
    assert get.call_args_list[1].kwargs["params"]["temperature_unit"] == "fahrenheit"
    d = tile_data_to_dict(cmd.get_board_tiles()["now"], tile, cmd.command_name, set())
    assert tile.value == "72°"
    assert tile.label == "Slight rain"
    assert tile.icon == "weather-rainy"
    assert tile.detail == "H 78 · L 61 · Boston"
    assert d["shape"] == "value" and d["value"] == "72°"


def test_no_location_is_the_tiles_error(cmd):
    with patch.object(mod, "_get_current_location", return_value=None):
        with pytest.raises(ValueError, match="No location"):
            cmd.tile_data("now", {}, MagicMock())


@pytest.mark.parametrize("code,day,icon", [
    (0, True, "weather-sunny"), (0, False, "weather-night"), (2, True, "weather-partly-cloudy"),
    (3, True, "weather-cloudy"), (45, True, "weather-fog"), (53, True, "weather-rainy"),
    (65, True, "weather-pouring"), (66, True, "weather-snowy-rainy"), (73, True, "weather-snowy"),
    (86, True, "weather-snowy"), (81, True, "weather-pouring"), (95, True, "weather-lightning-rainy"),
])
def test_icons(code, day, icon):
    assert mod._wmo_icon(code, day) == icon


def test_the_tile_has_a_preview_for_the_store(cmd):
    if not hasattr(cmd, "get_tile_preview"):
        pytest.skip("SDK before 0.26.0")
    tile = cmd.get_board_tiles()["now"]
    assert cmd.get_tile_preview(tile)["value"] == "72°"


HOURLY = {"hourly": {"time": [1797361200, 1797364800, 1797368400],
                     "temperature_2m": [41.5, 40.2, None], "apparent_temperature": [37.0, 35.9, 35.1]}}


def test_the_next24_chart(cmd):
    with patch.object(mod.httpx, "get", side_effect=[_resp(GEO), _resp(HOURLY)]) as get:
        tile = cmd.tile_data("next24", {"location": "Boston"}, MagicMock())
    api = get.call_args_list[1].kwargs["params"]
    assert api["forecast_hours"] == 24 and api["timeformat"] == "unixtime" and api["temperature_unit"] == "fahrenheit"
    d = tile_data_to_dict(cmd.get_board_tiles()["next24"], tile, cmd.command_name, set())
    assert d["kind"] == "line" and d["unit"] == "°F"
    assert d["series"][0] == {"label": "Temperature",
                              "points": [[1797361200000, 41.5], [1797364800000, 40.2], [1797368400000, None]]}
    assert d["series"][1]["label"] == "Feels like"


def test_the_next24_chart_in_celsius(cmd):
    cmd._storage.get_secret.side_effect = lambda k: "metric" if k == "OPENMETEO_UNITS" else None
    with patch.object(mod.httpx, "get", side_effect=[_resp(GEO), _resp(HOURLY)]) as get:
        tile = cmd.tile_data("next24", {"location": "Boston"}, MagicMock())
    assert "temperature_unit" not in get.call_args_list[1].kwargs["params"]
    assert tile.unit == "°C"
