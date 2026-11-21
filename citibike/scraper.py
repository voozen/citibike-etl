from datetime import datetime, timezone
import hashlib
from pathlib import Path
import re
import time
import urllib.error
import urllib.request
from bs4 import BeautifulSoup
from pymongo import UpdateOne
from .locking import database_lock
from .settings import SCRAPED_DIR, WEATHER_SCRAPE_URL, WIKIPEDIA_SCRAPE_URL

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)
FOOTNOTE_RE = re.compile(r"\[\s*\d+\s*\](?:\s*:\s*\d+)?")
SLUG_RE = re.compile(r"[^a-z0-9]+")


def fetch_html(url: str, cache_name: str, refresh: bool = False) -> tuple[str, dict]:
    SCRAPED_DIR.mkdir(parents=True, exist_ok=True)
    cache_path = SCRAPED_DIR / cache_name
    if cache_path.exists() and not refresh:
        html = cache_path.read_text(encoding="utf-8")
        digest = hashlib.sha256(html.encode("utf-8")).hexdigest()
        return html, {"url": url, "source": "cache", "bytes": len(html), "sha256": digest}

    last_exc = None
    for attempt in range(1, 5):
        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": USER_AGENT,
                "Accept": "text/html,application/xhtml+xml",
                "Accept-Language": "en-US,en;q=0.9",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=25) as resp:
                raw = resp.read()
                html = raw.decode("utf-8", errors="replace")
                cache_path.write_text(html, encoding="utf-8")
                digest = hashlib.sha256(html.encode("utf-8")).hexdigest()
                return html, {"url": url, "source": "network", "bytes": len(html), "sha256": digest}
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_exc = exc
            if attempt < 4:
                time.sleep(attempt * 1.5)
    if cache_path.exists():
        html = cache_path.read_text(encoding="utf-8")
        digest = hashlib.sha256(html.encode("utf-8")).hexdigest()
        return html, {"url": url, "source": "cache_fallback", "bytes": len(html), "sha256": digest}
    raise RuntimeError(f"Nie udało się pobrać strony HTML do web scrapingu ({url}): {last_exc}")


def _parse_numeric(cell: str, allow_trace: bool = False) -> float:
    cleaned = cell.strip()
    if allow_trace and cleaned.upper() in {"T", "TRACE"}:
        return 0.001
    if cleaned in {"-", "—", "N/A", ""}:
        raise ValueError(f"Brak wartości liczbowej: {cell!r}")
    value = float(cleaned)
    return value


def _classify_weather(temp_mean_c: float, precip_mm: float, snow_cm: float) -> str:
    if snow_cm > 0.0:
        return "opady_sniegu"
    if precip_mm >= 1.0:
        return "opady_deszczu"
    if temp_mean_c < 5.0:
        return "zimno_ponizej_5C"
    if temp_mean_c <= 22.0:
        return "umiarkowanie_5_22C"
    return "cieplo_powyzej_22C"


def parse_nyc_weather_2023(html: str, source_url: str = WEATHER_SCRAPE_URL) -> tuple[list[dict], dict]:
    soup = BeautifulSoup(html, "html.parser")
    daily_docs = []
    seen_dates = set()
    rejected = 0
    extremes = []
    station_info = {}

    for table in soup.find_all("table"):
        rows = table.find_all("tr")
        if not rows:
            continue
        header_cells = [c.get_text(" ", strip=True) for c in rows[0].find_all(["th", "td"])]
        if not header_cells:
            continue

        if "Weather Extremes" in header_cells[0]:
            for tr in rows[1:]:
                tds = [td.get_text(" ", strip=True) for td in tr.find_all("td")]
                if len(tds) >= 3:
                    extremes.append({"metric": tds[0], "value": tds[1], "period": tds[2]})
            continue

        if header_cells[:3] == ["Years", "Station", "Coordinates"]:
            all_cells = [c.get_text(" ", strip=True) for c in table.find_all("td")]
            if len(all_cells) >= 3:
                station_info = {
                    "years_covered": all_cells[0],
                    "station": all_cells[1],
                    "coordinates_label": all_cells[2],
                }
            continue

        if header_cells[0] == "Day" and any("High" in h for h in header_cells):
            for tr in rows[1:]:
                tds = [td.get_text(" ", strip=True) for td in tr.find_all("td")]
                if len(tds) < 5:
                    continue
                try:
                    dt = datetime.strptime(f"{tds[0]} 2023", "%B %d %Y").date()
                    high_f = _parse_numeric(tds[1])
                    low_f = _parse_numeric(tds[2])
                    precip_in = _parse_numeric(tds[3], allow_trace=True)
                    snow_in = _parse_numeric(tds[4], allow_trace=True)
                    if not (-40.0 <= low_f <= high_f <= 130.0):
                        raise ValueError("Temperatura poza zakresem fizycznym")
                    if precip_in < 0 or snow_in < 0:
                        raise ValueError("Ujemne opady")
                except ValueError:
                    rejected += 1
                    continue

                date_iso = dt.isoformat()
                if date_iso in seen_dates:
                    continue
                seen_dates.add(date_iso)

                high_c = round((high_f - 32.0) * 5.0 / 9.0, 2)
                low_c = round((low_f - 32.0) * 5.0 / 9.0, 2)
                mean_c = round((high_c + low_c) / 2.0, 2)
                precip_mm = round(precip_in * 25.4, 2)
                snow_cm = round(snow_in * 2.54, 2)

                daily_docs.append(
                    {
                        "_id": date_iso,
                        "date": date_iso,
                        "month": dt.month,
                        "day": dt.day,
                        "weekday": dt.weekday(),
                        "temp_max_f": high_f,
                        "temp_min_f": low_f,
                        "temp_max_c": high_c,
                        "temp_min_c": low_c,
                        "temp_mean_c": mean_c,
                        "precip_in": precip_in,
                        "precip_mm": precip_mm,
                        "snow_in": snow_in,
                        "snow_cm": snow_cm,
                        "is_rainy": precip_mm >= 1.0,
                        "is_snowy": snow_cm > 0.0,
                        "weather_category": _classify_weather(mean_c, precip_mm, snow_cm),
                        "source_url": source_url,
                    }
                )

    daily_docs.sort(key=lambda d: d["_id"])
    if len(daily_docs) != 365:
        raise RuntimeError(
            f"Oczekiwano 365 dziennych rekordów pogodowych za rok 2023, otrzymano {len(daily_docs)}."
        )

    rainy_days = sum(1 for d in daily_docs if d["is_rainy"])
    snowy_days = sum(1 for d in daily_docs if d["is_snowy"])
    mean_annual_c = round(sum(d["temp_mean_c"] for d in daily_docs) / len(daily_docs), 2)
    total_precip_mm = round(sum(d["precip_mm"] for d in daily_docs), 2)

    summary_doc = {
        "_id": "nyc_2023_weather",
        "city": "New York City",
        "year": 2023,
        "days_count": len(daily_docs),
        "rejected_rows": rejected,
        "mean_temp_c": mean_annual_c,
        "max_temp_c": max(d["temp_max_c"] for d in daily_docs),
        "min_temp_c": min(d["temp_min_c"] for d in daily_docs),
        "total_precip_mm": total_precip_mm,
        "rainy_days": rainy_days,
        "snowy_days": snowy_days,
        "extremes": extremes,
        "station": station_info,
        "source_url": source_url,
    }
    return daily_docs, summary_doc


def parse_wikipedia_citibike(html: str, source_url: str = WIKIPEDIA_SCRAPE_URL) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    infobox = soup.find("table", class_="infobox")
    if not infobox:
        raise RuntimeError("Nie znaleziono tabeli infobox na stronie Wikipedia Citi Bike.")

    facts = []
    for tr in infobox.find_all("tr"):
        th = tr.find("th")
        td = tr.find("td")
        if not th or not td:
            continue
        raw_label = FOOTNOTE_RE.sub("", th.get_text(" ", strip=True)).strip()
        raw_value = FOOTNOTE_RE.sub("", td.get_text(" ", strip=True))
        raw_value = re.sub(r"\s+", " ", raw_value).strip()
        slug = SLUG_RE.sub("_", raw_label.lower()).strip("_")
        if not slug or not raw_value:
            continue
        facts.append(
            {
                "_id": slug,
                "label": raw_label,
                "value": raw_value,
                "source_url": source_url,
            }
        )

    if not facts:
        raise RuntimeError("Nie udało się wyekstrahować faktów o systemie Citi Bike z tabeli infobox.")
    return facts


def _upsert_documents(collection, docs: list[dict], timestamp: datetime) -> dict:
    ops = [
        UpdateOne(
            {"_id": doc["_id"]},
            {
                "$set": {**doc, "updated_at": timestamp},
                "$setOnInsert": {"first_imported_at": timestamp},
            },
            upsert=True,
        )
        for doc in docs
    ]
    res = collection.bulk_write(ops, ordered=False)
    return {
        "total": len(docs),
        "inserted_new": res.upserted_count,
        "updated_existing": res.matched_count,
        "stored_in_collection": collection.count_documents({}),
    }


def scrape_and_store(databases: list[tuple[str, object]], refresh: bool = False) -> dict:
    weather_html, weather_meta = fetch_html(WEATHER_SCRAPE_URL, "nyc_weather_2023.html", refresh=refresh)
    wiki_html, wiki_meta = fetch_html(WIKIPEDIA_SCRAPE_URL, "wikipedia_citibike.html", refresh=refresh)

    daily_docs, summary_doc = parse_nyc_weather_2023(weather_html)
    wiki_facts = parse_wikipedia_citibike(wiki_html)

    now = datetime.now(timezone.utc)
    report = {
        "scraped_at": now.isoformat(),
        "sources": {"weather": weather_meta, "wikipedia": wiki_meta},
        "databases": {},
    }

    for target_label, db in databases:
        with database_lock(db):
            w_stats = _upsert_documents(db.weather_daily, daily_docs, now)
            s_stats = _upsert_documents(db.weather_summary, [summary_doc], now)
            k_stats = _upsert_documents(db.system_history, wiki_facts, now)
            db.metadata.update_one(
                {"_id": "web_scraping"},
                {
                    "$set": {
                        "status": "complete",
                        "weather_days": len(daily_docs),
                        "system_facts": len(wiki_facts),
                        "sources": [WEATHER_SCRAPE_URL, WIKIPEDIA_SCRAPE_URL],
                        "updated_at": now,
                    },
                    "$setOnInsert": {"created_at": now},
                },
                upsert=True,
            )
            report["databases"][f"{target_label}:{db.name}"] = {
                "weather_daily": w_stats,
                "weather_summary": s_stats,
                "system_history": k_stats,
            }
            print(
                f"Web scraping -> [{target_label}:{db.name}]: pogoda 2023 = {w_stats['stored_in_collection']} dni "
                f"(nowe: {w_stats['inserted_new']}, zaktualizowane: {w_stats['updated_existing']}), "
                f"fakty systemowe = {k_stats['stored_in_collection']}.",
                flush=True,
            )

    return report
