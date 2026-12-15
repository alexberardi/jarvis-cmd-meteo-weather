# jarvis-cmd-meteo-weather

Weather command for [Jarvis](https://github.com/alexberardi/jarvis) using [Open-Meteo](https://open-meteo.com).

## Features

- **No API key required** — just install and go
- Current weather conditions (temperature, humidity, wind, feels-like)
- Forecasts up to 16 days out
- City lookup via Open-Meteo geocoding
- IP-based location fallback
- Imperial or metric units
- A **Weather** board tile: the temperature and conditions now, with today's high and low, for a place you pick or your default location (Jarvis Automation boards; needs jarvis-command-sdk 0.25.0 on the node, else the tile is simply not offered)
- A **Next 24 hours** chart tile: the temperature and what it feels like, hour by hour (needs jarvis-command-sdk 0.30.0 on the node, else the tile is not offered)

## Setup

1. Install via Jarvis Pantry or manually
2. Optionally configure:
   - **Units**: `imperial` (default) or `metric`
   - **Default Location**: `City,State,Country` (e.g., `Miami,FL,US`)

That's it — no API key, no signup.

## Voice Examples

- "What's the weather?"
- "What's the weather in Chicago?"
- "Will it rain tomorrow?"
- "What's the forecast this weekend?"

## License

MIT
