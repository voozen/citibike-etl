from datetime import datetime, timezone
import json
import math
from pathlib import Path
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pymongo import ReplaceOne
from .settings import OUTPUT

WEEKDAYS = ["Poniedziałek", "Wtorek", "Środa", "Czwartek", "Piątek", "Sobota", "Niedziela"]
MONTH_LABELS = ["Sty", "Lut", "Mar", "Kwi", "Maj", "Cze", "Lip", "Sie", "Wrz", "Paź", "Lis", "Gru"]
USER_LABELS = {"member": "Z abonamentem", "casual": "Bez abonamentu"}
BIKE_LABELS = {
    "classic_bike": "Rower klasyczny",
    "electric_bike": "Rower elektryczny",
    "docked_bike": "Rower stacyjny (docked)",
}
WEATHER_LABELS = {
    "cieplo_powyzej_22C": "Ciepło (>22°C, bez opadów)",
    "umiarkowanie_5_22C": "Umiarkowanie (5–22°C, bez opadów)",
    "zimno_ponizej_5C": "Zimno (<5°C, bez opadów)",
    "opady_deszczu": "Opady deszczu (>=1 mm)",
    "opady_sniegu": "Opady śniegu",
}


def _pearson_and_slope(xs: list[float], ys: list[float]) -> tuple[float, float, float]:
    n = len(xs)
    if n < 2:
        return 0.0, 0.0, 0.0
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    sxx = sum((x - mean_x) ** 2 for x in xs)
    syy = sum((y - mean_y) ** 2 for y in ys)
    sxy = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
    if sxx <= 0 or syy <= 0:
        return 0.0, 0.0, mean_y
    r = sxy / math.sqrt(sxx * syy)
    slope = sxy / sxx
    intercept = mean_y - slope * mean_x
    return r, slope, intercept


def compute_weather_correlation(days_data: list[dict], weather_docs: list[dict]) -> dict | None:
    if not days_data or not weather_docs:
        return None
    weather_by_date = {w["_id"]: w for w in weather_docs}
    joined = []
    for d in days_data:
        w = weather_by_date.get(d["_id"])
        if not w:
            continue
        joined.append(
            {
                "date": d["_id"],
                "count": d["count"],
                "mean_minutes": d["mean_minutes"],
                "casual_share": (d.get("casual_count", 0) / d["count"]) if d["count"] else 0.0,
                "electric_share": (d.get("electric_count", 0) / d["count"]) if d["count"] else 0.0,
                "temp_mean_c": w["temp_mean_c"],
                "temp_max_c": w["temp_max_c"],
                "precip_mm": w["precip_mm"],
                "snow_cm": w["snow_cm"],
                "is_rainy": w["is_rainy"],
                "weather_category": w["weather_category"],
            }
        )
    if len(joined) < 5:
        return None

    temps = [x["temp_mean_c"] for x in joined]
    counts = [float(x["count"]) for x in joined]
    durations = [x["mean_minutes"] for x in joined]
    precips = [x["precip_mm"] for x in joined]

    r_temp_rides, slope_temp_rides, intercept_temp_rides = _pearson_and_slope(temps, counts)
    r_temp_dur, slope_temp_dur, _ = _pearson_and_slope(temps, durations)
    r_precip_rides, slope_precip_rides, _ = _pearson_and_slope(precips, counts)

    dry_days = [x for x in joined if not x["is_rainy"]]
    rainy_days = [x for x in joined if x["is_rainy"]]

    categories = {}
    for item in joined:
        cat = item["weather_category"]
        categories.setdefault(cat, []).append(item)

    cat_order = [
        "cieplo_powyzej_22C",
        "umiarkowanie_5_22C",
        "zimno_ponizej_5C",
        "opady_deszczu",
        "opady_sniegu",
    ]
    by_category = []
    for cat in cat_order:
        items = categories.get(cat, [])
        if not items:
            continue
        by_category.append(
            {
                "category": cat,
                "label": WEATHER_LABELS.get(cat, cat),
                "days": len(items),
                "mean_daily_rides": sum(x["count"] for x in items) / len(items),
                "mean_duration_minutes": sum(x["mean_minutes"] for x in items) / len(items),
                "mean_casual_share_pct": 100.0 * sum(x["casual_share"] for x in items) / len(items),
            }
        )

    return {
        "matched_days": len(joined),
        "pearson_temp_vs_rides": r_temp_rides,
        "slope_rides_per_celsius": slope_temp_rides,
        "intercept_rides_temp": intercept_temp_rides,
        "pearson_temp_vs_duration": r_temp_dur,
        "slope_minutes_per_celsius": slope_temp_dur,
        "pearson_precip_vs_rides": r_precip_rides,
        "slope_rides_per_mm": slope_precip_rides,
        "mean_rides_dry_day": (sum(x["count"] for x in dry_days) / len(dry_days)) if dry_days else 0.0,
        "mean_rides_rainy_day": (sum(x["count"] for x in rainy_days) / len(rainy_days)) if rainy_days else 0.0,
        "by_category": by_category,
        "daily_points": joined,
    }


def _aggregate_from_trips_collection(db) -> dict:
    pipelines = {
        "summary": [
            {
                "$group": {
                    "_id": None,
                    "count": {"$sum": 1},
                    "mean_minutes": {"$avg": {"$divide": ["$duration_seconds", 60]}},
                    "stddev_minutes": {"$stdDevPop": {"$divide": ["$duration_seconds", 60]}},
                    "min_started_at": {"$min": "$started_at_local"},
                    "max_started_at": {"$max": "$started_at_local"},
                    "missing_start_station": {
                        "$sum": {"$cond": [{"$eq": ["$start_station_id", None]}, 1, 0]}
                    },
                }
            }
        ],
        "hours": [{"$group": {"_id": "$start_hour", "count": {"$sum": 1}}}, {"$sort": {"_id": 1}}],
        "weekdays": [{"$group": {"_id": "$start_weekday", "count": {"$sum": 1}}}, {"$sort": {"_id": 1}}],
        "months": [{"$group": {"_id": "$start_month", "count": {"$sum": 1}}}, {"$sort": {"_id": 1}}],
        "users": [
            {
                "$group": {
                    "_id": "$member_casual",
                    "count": {"$sum": 1},
                    "mean_minutes": {"$avg": {"$divide": ["$duration_seconds", 60]}},
                    "stddev_minutes": {"$stdDevPop": {"$divide": ["$duration_seconds", 60]}},
                }
            },
            {"$sort": {"_id": 1}},
        ],
        "bikes": [
            {
                "$group": {
                    "_id": "$rideable_type",
                    "count": {"$sum": 1},
                    "mean_minutes": {"$avg": {"$divide": ["$duration_seconds", 60]}},
                    "stddev_minutes": {"$stdDevPop": {"$divide": ["$duration_seconds", 60]}},
                }
            },
            {"$sort": {"count": -1, "_id": 1}},
        ],
        "stations": [
            {"$match": {"start_station_id": {"$ne": None}}},
            {
                "$group": {
                    "_id": "$start_station_id",
                    "name": {"$min": "$start_station_name"},
                    "count": {"$sum": 1},
                }
            },
            {"$sort": {"count": -1, "_id": 1}},
            {"$limit": 10},
        ],
    }
    values = next(db.trips.aggregate([{"$facet": pipelines}], allowDiskUse=True), None)
    if not values or not values["summary"]:
        raise RuntimeError("Brak rekordów w kolekcji trips.")
    values["summary"] = values["summary"][0]
    del values["summary"]["_id"]
    return values


def _load_mapreduce_results(db) -> dict:
    stored = {doc["_id"]: doc["data"] for doc in db.results.find({})}
    required = {"summary", "hours", "weekdays", "months", "users", "stations"}
    if not required.issubset(stored):
        return None
    return {
        "summary": stored["summary"],
        "quality": stored.get("quality", {}),
        "hours": stored["hours"],
        "weekdays": stored["weekdays"],
        "months": stored["months"],
        "users": stored["users"],
        "bikes": stored.get("bikes", []),
        "days": stored.get("days", []),
        "stations": stored["stations"][:10],
        "total_distinct_stations": stored.get("total_distinct_stations"),
    }


def analyze(db, output_dir=None, secondary_dbs=None):
    meta = db.metadata.find_one({"_id": "dataset"})
    if not meta or meta.get("status") != "complete":
        raise RuntimeError("Przetwarzanie danych nie zostało jeszcze ukończone.")

    output_dir = Path(output_dir) if output_dir else OUTPUT / ("demo" if meta["mode"] == "sample" else "full")
    output_dir.mkdir(parents=True, exist_ok=True)

    engine = meta.get("engine", "mongodb_aggregation")
    if engine == "hadoop_streaming_mapreduce":
        print("Odczytywanie zagregowanych wyników Hadoop MapReduce z bazy MongoDB...", flush=True)
        values = _load_mapreduce_results(db)
        if values is None:
            raise RuntimeError("Brak zapisanych agregatów MapReduce w kolekcji results.")
    else:
        print("Wykonywanie agregacji w MongoDB...", flush=True)
        values = _aggregate_from_trips_collection(db)

    weather_docs = list(db.weather_daily.find({}).sort("_id", 1))
    weather_summary = db.weather_summary.find_one({"_id": "nyc_2023_weather"})
    if weather_summary:
        weather_summary = {
            k: v
            for k, v in weather_summary.items()
            if k not in {"updated_at", "first_imported_at"}
        }
    system_facts = [
        {"id": doc["_id"], "label": doc["label"], "value": doc["value"], "source_url": doc["source_url"]}
        for doc in db.system_history.find({}).sort("_id", 1)
    ]

    correlation = compute_weather_correlation(values.get("days", []), weather_docs)
    if correlation is not None:
        values["weather_correlation"] = {
            k: v for k, v in correlation.items() if k != "daily_points"
        }
    if weather_summary:
        values["weather_summary"] = weather_summary
    if system_facts:
        values["system_facts"] = system_facts

    values["mode"] = meta["mode"]
    values["engine"] = engine
    values["database"] = db.name
    values["hdfs_input_dir"] = meta.get("hdfs_input_dir")
    values["hdfs_bytes"] = meta.get("hdfs_bytes")
    values["yarn_application_id"] = meta.get("yarn_application_id")
    values["generated_at"] = datetime.now(timezone.utc).isoformat()
    values["import_files"] = [
        {
            "file": item["_id"],
            "position": item["position"],
            "counts": item["counts"],
            "complete": item["complete"],
        }
        for item in db.imports.find().sort("_id", 1)
    ]

    now = datetime.now(timezone.utc)
    all_target_dbs = [db] + list(secondary_dbs or [])
    weather_by_date = {w["_id"]: w for w in weather_docs}
    daily_docs = []
    for d in values.get("days", []):
        w = weather_by_date.get(d["_id"], {})
        dt_obj = datetime.strptime(d["_id"], "%Y-%m-%d")
        cat = w.get("weather_category", "")
        daily_docs.append(
            {
                "_id": d["_id"],
                "date": dt_obj,
                "date_str": d["_id"],
                "month": dt_obj.month,
                "month_name": MONTH_LABELS[dt_obj.month - 1],
                "weekday": dt_obj.weekday(),
                "weekday_name": WEEKDAYS[dt_obj.weekday()],
                "rides_count": d["count"],
                "mean_duration_min": round(d["mean_minutes"], 2),
                "stddev_duration_min": round(d.get("stddev_minutes", 0.0), 2),
                "member_count": d.get("member_count", 0),
                "casual_count": d.get("casual_count", 0),
                "electric_count": d.get("electric_count", 0),
                "classic_count": max(d["count"] - d.get("electric_count", 0), 0),
                "temp_mean_c": w.get("temp_mean_c"),
                "temp_max_c": w.get("temp_max_c"),
                "temp_min_c": w.get("temp_min_c"),
                "precip_mm": w.get("precip_mm"),
                "snow_cm": w.get("snow_cm"),
                "is_rainy": w.get("is_rainy", False),
                "weather_category": cat,
                "weather_label": WEATHER_LABELS.get(cat, cat),
            }
        )
    hourly_docs = [
        {
            "_id": h["_id"],
            "hour": h["_id"],
            "rides_count": h["count"],
            "mean_duration_min": round(h.get("mean_minutes", 0.0), 2),
        }
        for h in values.get("hours", [])
    ]
    station_docs = [
        {
            "_id": s["_id"],
            "rank": idx + 1,
            "station_id": s["_id"],
            "station_name": s.get("name") or s["_id"],
            "rides_count": s["count"],
            "mean_duration_min": round(s.get("mean_minutes", 0.0), 2),
        }
        for idx, s in enumerate(values.get("stations", []))
    ]

    for target_db in all_target_dbs:
        target_db.results.bulk_write(
            [
                ReplaceOne({"_id": key}, {"_id": key, "data": value, "updated_at": now}, upsert=True)
                for key, value in values.items()
            ],
            ordered=False,
        )
        if daily_docs:
            target_db.daily_analytics.bulk_write(
                [ReplaceOne({"_id": doc["_id"]}, doc, upsert=True) for doc in daily_docs],
                ordered=False,
            )
        if hourly_docs:
            target_db.hourly_stats.bulk_write(
                [ReplaceOne({"_id": doc["_id"]}, doc, upsert=True) for doc in hourly_docs],
                ordered=False,
            )
        if station_docs:
            target_db.station_rankings.bulk_write(
                [ReplaceOne({"_id": doc["_id"]}, doc, upsert=True) for doc in station_docs],
                ordered=False,
            )

    serializable_values = {k: v for k, v in values.items() if k != "days"}
    if "days" in values:
        serializable_values["days_count"] = len(values["days"])
    (output_dir / "wyniki.json").write_text(
        json.dumps(serializable_values, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    plot(values, correlation, output_dir)
    print(f"Zapisano raport i wykresy w {output_dir} (liczba przejazdów: {values['summary']['count']:,}).", flush=True)
    return values, output_dir


def plot(values, correlation, directory: Path):
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 11,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "figure.facecolor": "white",
            "axes.titleweight": "bold",
        }
    )
    suffix = "Citi Bike NYC 2023 (próbka)" if values["mode"] == "sample" else "Citi Bike NYC 2023 (HDFS + MapReduce)"
    for key, domain, labels, title, filename in [
        (
            "hours",
            list(range(24)),
            [str(x) for x in range(24)],
            "Liczba przejazdów według godziny rozpoczęcia",
            "01_godziny.png",
        ),
        (
            "weekdays",
            list(range(7)),
            WEEKDAYS,
            "Liczba przejazdów według dnia tygodnia",
            "02_dni_tygodnia.png",
        ),
    ]:
        lookup = {r["_id"]: r["count"] for r in values[key]}
        fig, ax = plt.subplots(figsize=(11, 5.5), layout="constrained")
        ax.bar(labels, [lookup.get(x, 0) for x in domain], color="#126782")
        ax.set(
            title=f"{title}\n{suffix}",
            ylabel="Liczba przejazdów",
            xlabel="Godzina (America/New_York)" if key == "hours" else "Dzień tygodnia",
        )
        if key == "weekdays":
            ax.tick_params(axis="x", labelrotation=20)
        ax.ticklabel_format(axis="y", style="plain")
        ax.grid(axis="y", alpha=0.18)
        fig.savefig(directory / filename, dpi=160)
        plt.close(fig)

    fig, ax = plt.subplots(figsize=(9.5, 5.5), layout="constrained")
    bars = ax.bar(
        [USER_LABELS.get(x["_id"], x["_id"]) for x in values["users"]],
        [x["mean_minutes"] for x in values["users"]],
        color=["#e09f3e", "#126782"][: len(values["users"])],
    )
    ax.bar_label(bars, fmt="%.2f min", padding=4)
    ax.margins(y=0.15)
    ax.set(title=f"Średni czas przejazdu według typu użytkownika\n{suffix}", ylabel="Minuty")
    ax.grid(axis="y", alpha=0.18)
    fig.savefig(directory / "03_czas_jazdy.png", dpi=160)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(12, 7), layout="constrained")
    stations = list(reversed(values["stations"][:10]))
    ax.barh([str(x["name"] or x["_id"]) for x in stations], [x["count"] for x in stations], color="#126782")
    ax.ticklabel_format(axis="x", style="plain")
    ax.set(title=f"10 najpopularniejszych stacji początkowych\n{suffix}", xlabel="Liczba rozpoczętych przejazdów")
    ax.grid(axis="x", alpha=0.18)
    fig.savefig(directory / "04_stacje.png", dpi=160)
    plt.close(fig)

    month_lookup = {r["_id"]: r["count"] for r in values.get("months", [])}
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.2), layout="constrained")
    axes[0].bar(MONTH_LABELS, [month_lookup.get(m, 0) for m in range(1, 13)], color="#2a9d8f")
    axes[0].set(title="Sezonowość miesięczna przejazdów", ylabel="Liczba przejazdów", xlabel="Miesiąc 2023")
    axes[0].ticklabel_format(axis="y", style="plain")
    axes[0].grid(axis="y", alpha=0.18)

    bikes = values.get("bikes", [])
    if bikes:
        b_bars = axes[1].bar(
            [BIKE_LABELS.get(b["_id"], b["_id"]) for b in bikes],
            [b["count"] for b in bikes],
            color=["#126782", "#e76f51", "#8d99ae"][: len(bikes)],
        )
        axes[1].bar_label(b_bars, labels=[f"{b['count']:,}".replace(",", " ") for b in bikes], padding=4, fontsize=9)
        axes[1].margins(y=0.15)
        axes[1].ticklabel_format(axis="y", style="plain")
        axes[1].set(title="Udział typów rowerów", ylabel="Liczba przejazdów")
        axes[1].tick_params(axis="x", labelrotation=12)
        axes[1].grid(axis="y", alpha=0.18)
    fig.suptitle(f"Rozkład miesięczny oraz struktura floty – {suffix}", fontweight="bold")
    fig.savefig(directory / "05_miesiace_flota.png", dpi=160)
    plt.close(fig)

    has_weather_plot = False
    if correlation and len(correlation.get("daily_points", [])) >= 5:
        pts = correlation["daily_points"]
        fig, axes = plt.subplots(1, 2, figsize=(13.5, 5.6), layout="constrained")
        dry = [p for p in pts if not p["is_rainy"]]
        wet = [p for p in pts if p["is_rainy"]]
        if dry:
            axes[0].scatter(
                [p["temp_mean_c"] for p in dry],
                [p["count"] for p in dry],
                color="#2a9d8f",
                alpha=0.72,
                label="Dni bez opadów (<1 mm)",
            )
        if wet:
            axes[0].scatter(
                [p["temp_mean_c"] for p in wet],
                [p["count"] for p in wet],
                color="#e76f51",
                alpha=0.78,
                label="Dni deszczowe (>=1 mm)",
            )
        xs = sorted(p["temp_mean_c"] for p in pts)
        slope = correlation["slope_rides_per_celsius"]
        intercept = correlation["intercept_rides_temp"]
        axes[0].plot(
            [xs[0], xs[-1]],
            [intercept + slope * xs[0], intercept + slope * xs[-1]],
            color="#18313d",
            linewidth=2,
            linestyle="--",
            label=f"Regresja (r = {correlation['pearson_temp_vs_rides']:.2f})",
        )
        axes[0].set(
            title="Średnia temperatura dobowa vs liczba przejazdów",
            xlabel="Średnia temperatura dobowa w NYC (°C) – Web Scraping",
            ylabel="Dzienna liczba przejazdów – MapReduce",
        )
        axes[0].ticklabel_format(axis="y", style="plain")
        axes[0].legend(fontsize=9)
        axes[0].grid(alpha=0.18)

        cats = correlation["by_category"]
        c_bars = axes[1].barh(
            [c["label"] for c in reversed(cats)],
            [c["mean_daily_rides"] for c in reversed(cats)],
            color="#126782",
        )
        axes[1].bar_label(
            c_bars,
            labels=[f"{c['mean_daily_rides']:,.0f}".replace(",", " ") for c in reversed(cats)],
            padding=4,
            fontsize=9,
        )
        axes[1].margins(x=0.22)
        axes[1].ticklabel_format(axis="x", style="plain")
        axes[1].set(
            title="Średnia dzienna liczba przejazdów wg pogody",
            xlabel="Średnia liczba przejazdów dziennie",
        )
        axes[1].grid(axis="x", alpha=0.18)
        fig.suptitle(f"Korelacja danych z Web Scrapingu (pogoda NYC) z agregatami Hadoop MapReduce", fontweight="bold")
        fig.savefig(directory / "06_pogoda_przejazdy.png", dpi=160)
        plt.close(fig)
        has_weather_plot = True

    save_html(values, directory, has_weather_plot=has_weather_plot)


def save_html(values, directory: Path, has_weather_plot: bool = False):
    n = f"{values['summary']['count']:,}".replace(",", " ")
    mean_min = values["summary"]["mean_minutes"]
    std_min = values["summary"].get("stddev_minutes", 0.0)
    scope = "Próbka danych" if values["mode"] == "sample" else "Pełny zbiór roczny 2023 (HDFS + Hadoop MapReduce)"
    engine_label = (
        f"Hadoop Streaming MapReduce ({values.get('yarn_application_id') or 'YARN'})"
        if values.get("engine") == "hadoop_streaming_mapreduce"
        else "MongoDB Aggregation Framework"
    )
    hdfs_info = (
        f" | <b>HDFS:</b> {values['hdfs_input_dir']} ({values['hdfs_bytes'] / 1e9:.2f} GB)"
        if values.get("hdfs_input_dir") and values.get("hdfs_bytes")
        else ""
    )

    chart_items = [
        ("01_godziny.png", "Liczba przejazdów według godziny rozpoczęcia"),
        ("02_dni_tygodnia.png", "Liczba przejazdów według dnia tygodnia"),
        ("03_czas_jazdy.png", "Średni czas przejazdu według typu użytkownika"),
        ("04_stacje.png", "10 najpopularniejszych stacji początkowych"),
        ("05_miesiace_flota.png", "Sezonowość miesięczna oraz udział typów rowerów"),
    ]
    if has_weather_plot:
        chart_items.append(
            ("06_pogoda_przejazdy.png", "Korelacja pogody w NYC (Web Scraping) z ruchem rowerowym (MapReduce)")
        )

    figures = "".join(
        f'<figure><img src="{name}" alt="{label}"><figcaption>{label}</figcaption></figure>'
        for name, label in chart_items
    )
    user_rows = "".join(
        f"<tr><td>{USER_LABELS.get(u['_id'], u['_id'])}</td><td>{u['count']:,}</td><td>{u['mean_minutes']:.2f} min</td><td>{u['stddev_minutes']:.2f} min</td></tr>".replace(
            ",", " "
        )
        for u in values["users"]
    )
    bike_rows = "".join(
        f"<tr><td>{BIKE_LABELS.get(b['_id'], b['_id'])}</td><td>{b['count']:,}</td><td>{b['mean_minutes']:.2f} min</td><td>{b['stddev_minutes']:.2f} min</td></tr>".replace(
            ",", " "
        )
        for b in values.get("bikes", [])
    )
    station_rows = "".join(
        f"<tr><td>{i + 1}</td><td>{s['name'] or s['_id']}</td><td>{s['_id']}</td><td>{s['count']:,}</td></tr>".replace(
            ",", " "
        )
        for i, s in enumerate(values["stations"][:10])
    )

    weather_section = ""
    corr = values.get("weather_correlation")
    if corr:
        cat_rows = "".join(
            f"<tr><td>{c['label']}</td><td>{c['days']}</td><td>{c['mean_daily_rides']:,.0f}</td>"
            f"<td>{c['mean_duration_minutes']:.2f} min</td><td>{c['mean_casual_share_pct']:.1f}%</td></tr>".replace(
                ",", " "
            )
            for c in corr.get("by_category", [])
        )
        weather_section = f"""
<h2>Analiza łączona: Pogoda w Nowym Jorku (Web Scraping) vs Przejazdy (Hadoop MapReduce)</h2>
<div class="stats">
  <div><b>r = {corr['pearson_temp_vs_rides']:.3f}</b>korelacja Pearsona (temperatura vs liczba przejazdów)</div>
  <div><b>{corr['slope_rides_per_celsius']:+,.0f} / °C</b>przyrost dziennych przejazdów na +1°C</div>
  <div><b>r = {corr['pearson_precip_vs_rides']:.3f}</b>korelacja Pearsona (opady mm vs liczba przejazdów)</div>
</div>
<table><thead><tr><th>Warunki pogodowe (NYC 2023)</th><th>Liczba dni</th><th>Średnio przejazdów / dzień</th><th>Średni czas jazdy</th><th>Udział użytkowników casual</th></tr></thead><tbody>{cat_rows}</tbody></table>
"""

    wiki_section = ""
    if values.get("system_facts"):
        fact_rows = "".join(
            f"<tr><td>{f['label']}</td><td>{f['value']}</td></tr>" for f in values["system_facts"]
        )
        wiki_section = f"""
<h2>Informacje o systemie Citi Bike (Web Scraping – Wikipedia)</h2>
<table><thead><tr><th>Parametr</th><th>Wartość</th></tr></thead><tbody>{fact_rows}</tbody></table>
"""

    bike_section = (
        f"<h2>Zestawienie według typu roweru</h2><table><thead><tr><th>Typ roweru</th><th>Liczba przejazdów</th><th>Średni czas</th><th>Odchylenie std.</th></tr></thead><tbody>{bike_rows}</tbody></table>"
        if bike_rows
        else ""
    )

    page = f"""<!doctype html><html lang="pl"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Citi Bike NYC 2023 – wyniki analizy Big Data</title>
<style>
body{{font:16px/1.6 system-ui,sans-serif;max-width:1100px;margin:40px auto;padding:0 24px;color:#18313d;background:#f6f8fa}}
h1,h2{{line-height:1.25}}
.scope{{padding:14px 18px;background:#dcefe8;border-left:5px solid #126782}}
.stats{{display:flex;gap:32px;flex-wrap:wrap;margin:24px 0}}
.stats div{{background:white;padding:14px 20px;border:1px solid #dce2e5;border-radius:6px;min-width:200px}}
.stats b{{display:block;font-size:26px;color:#126782}}
figure{{margin:24px 0;padding:16px;background:white;border:1px solid #dce2e5;border-radius:6px}}
figcaption{{font-weight:600;margin-top:8px;color:#335c67}}
img{{width:100%;height:auto}}
table{{width:100%;border-collapse:collapse;background:white;margin:16px 0;border:1px solid #dce2e5}}
th,td{{padding:10px 14px;text-align:left;border-bottom:1px solid #dce2e5}}
th{{background:#dce9ee}}
a{{color:#126782}}
</style>
<h1>Analiza przejazdów Citi Bike NYC (2023) – Architektura Big Data</h1>
<p class="scope"><b>Zakres:</b> {scope} | <b>Silnik:</b> {engine_label} | <b>Baza MongoDB:</b> {values['database']}{hdfs_info}</p>
<div class="stats">
  <div><b>{n}</b>przeanalizowanych przejazdów</div>
  <div><b>{mean_min:.2f} min</b>średni czas jazdy</div>
  <div><b>{std_min:.2f} min</b>odchylenie standardowe czasu</div>
</div>
<p><a href="wyniki.json">Pobierz zagregowane wyniki (wyniki.json)</a></p>
<h2>Zestawienie według typu użytkownika</h2>
<table><thead><tr><th>Typ użytkownika</th><th>Liczba przejazdów</th><th>Średni czas</th><th>Odchylenie std.</th></tr></thead><tbody>{user_rows}</tbody></table>
{bike_section}
{weather_section}
<h2>Top 10 stacji początkowych</h2>
<table><thead><tr><th>#</th><th>Stacja</th><th>ID</th><th>Liczba przejazdów</th></tr></thead><tbody>{station_rows}</tbody></table>
{wiki_section}
<h2>Wizualizacje statystyczne</h2>
{figures}
</html>"""
    (directory / "wyniki.html").write_text(page, encoding="utf-8")
