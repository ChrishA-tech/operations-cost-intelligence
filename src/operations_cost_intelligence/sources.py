import json, time, urllib.request, urllib.error
from datetime import datetime, timedelta, timezone
from .errors import SourceError

CARBON="https://api.carbonintensity.org.uk"
WEATHER="https://api.open-meteo.com/v1/forecast"

def fetch_json(url, timeout=20, retries=2, opener=None):
    last=None
    for attempt in range(retries+1):
        try:
            req=urllib.request.Request(url, headers={"Accept":"application/json","User-Agent":"operations-cost-intelligence/1.0"})
            with (opener or urllib.request.urlopen)(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as exc:  # network, HTTP, JSON
            last=exc
            if attempt<retries: time.sleep(0.5*(attempt+1))
    raise SourceError(f"live source failed for {url}: {last}") from last

def carbon_rows(days=14, now=None, fetch=fetch_json):
    now=now or datetime.now(timezone.utc)
    end=now.replace(minute=0,second=0,microsecond=0)
    start=end-timedelta(days=days)
    fmt="%Y-%m-%dT%H:%MZ"
    url=f"{CARBON}/intensity/{start.strftime(fmt)}/{end.strftime(fmt)}"
    payload=fetch(url)
    data=payload.get("data") if isinstance(payload,dict) else None
    if not isinstance(data,list) or not data:
        raise SourceError("carbon intensity schema drift: data list missing")
    rows=[]
    for item in data:
        try:
            inten=item["intensity"]; rows.append({
                "period_start":item["from"],"period_end":item["to"],
                "forecast_intensity":inten.get("forecast"),
                "actual_intensity":inten.get("actual"),
                "intensity_index":inten.get("index")})
        except Exception as exc:
            raise SourceError(f"carbon intensity schema drift: {item!r}") from exc
    return rows, url

def generation_mix(days=14, now=None, fetch=fetch_json):
    """Half-hourly generation mix over the window.

    The latest-only /generation endpoint returned an empty object on
    19 December 2026 while the ranged endpoint returned full data, so the
    ranged form is used. It also gives a proper time-series fact table.
    Empty or drifting payloads fail loudly; there is no fallback data.
    """
    now=now or datetime.now(timezone.utc)
    end=now.replace(minute=0,second=0,microsecond=0)
    start=end-timedelta(days=days)
    fmt="%Y-%m-%dT%H:%MZ"
    url=f"{CARBON}/generation/{start.strftime(fmt)}/{end.strftime(fmt)}"
    payload=fetch(url); data=payload.get("data") if isinstance(payload,dict) else None
    if not isinstance(data,list) or not data:
        raise SourceError("generation mix schema drift: data list missing")
    rows=[]
    for item in data:
        mix=item.get("generationmix") if isinstance(item,dict) else None
        if not isinstance(mix,list) or not mix or not item.get("from"):
            raise SourceError(f"generation mix schema drift: {item!r}")
        for m in mix:
            try:
                rows.append({"period_start":item["from"],"fuel":m["fuel"],"perc":float(m["perc"])})
            except Exception as exc:
                raise SourceError(f"generation mix schema drift: {m!r}") from exc
    return rows, url

def weather_rows(lat=53.41, lon=-2.98, past_days=14, fetch=fetch_json):
    url=(f"{WEATHER}?latitude={lat}&longitude={lon}"
         f"&hourly=temperature_2m,wind_speed_10m,precipitation"
         f"&past_days={past_days}&forecast_days=1&timezone=UTC")
    payload=fetch(url); hourly=payload.get("hourly",{})
    times=hourly.get("time")
    if not isinstance(times,list) or not times:
        raise SourceError("weather schema drift: hourly.time missing")
    rows=[]
    for i,t in enumerate(times):
        rows.append({"hour_start":t+":00Z" if len(t)==16 else t,
            "temperature_c":hourly["temperature_2m"][i],
            "wind_kmh":hourly["wind_speed_10m"][i],
            "precipitation_mm":hourly["precipitation"][i]})
    return rows, url
