#!/usr/bin/env python3
from collections import Counter
import csv
import json
import os
import sys

sys.path.insert(0, os.getcwd())

try:
    from citibike.cleaning import REQUIRED_COLUMNS, STANDARD_COLUMNS, clean_csv_fields
except ImportError:
    from cleaning import REQUIRED_COLUMNS, STANDARD_COLUMNS, clean_csv_fields

FLUSH_EVERY = 600_000


def _welford_add(state: list, x: float):
    n = state[0] + 1
    delta = x - state[1]
    mean = state[1] + delta / n
    m2 = state[2] + delta * (x - mean)
    state[0] = n
    state[1] = mean
    state[2] = m2


def run_mapper(instream=None, outstream=None):
    instream = instream or sys.stdin
    outstream = outstream or sys.stdout

    col_index = {name: idx for idx, name in enumerate(STANDARD_COLUMNS)}

    summary = None
    quality = Counter()
    moments = {}
    days = {}
    stations = {}
    buffered = 0

    def emit(cat: str, subkey: str, payload):
        outstream.write(f"{cat}|{subkey}\t{json.dumps(payload, ensure_ascii=False, separators=(',', ':'))}\n")

    def flush():
        nonlocal summary, buffered
        if summary is not None:
            emit("SUMMARY", "all", summary)
            summary = None
        for k, v in quality.items():
            if v:
                emit("QUALITY", k, v)
        quality.clear()
        for (cat, subkey), state in moments.items():
            emit(cat, str(subkey), state)
        moments.clear()
        for day_iso, state in days.items():
            emit("DAY", day_iso, state)
        days.clear()
        for st_id, state in stations.items():
            emit("STATION", st_id, state)
        stations.clear()
        buffered = 0

    reader = csv.reader(instream)
    for raw_fields in reader:
        if not raw_fields:
            continue
        if raw_fields[0].startswith("\ufeff"):
            raw_fields[0] = raw_fields[0].lstrip("\ufeff")

        if len(raw_fields) == len(REQUIRED_COLUMNS) and raw_fields[0].strip() == "ride_id" and set(
            f.strip() for f in raw_fields
        ) == REQUIRED_COLUMNS:
            col_index = {f.strip(): idx for idx, f in enumerate(raw_fields)}
            continue

        quality["read"] += 1
        buffered += 1

        parsed, reason = clean_csv_fields(raw_fields, col_index)
        if reason is not None:
            quality["rejected"] += 1
            quality["reject_" + reason] += 1
            if buffered >= FLUSH_EVERY:
                flush()
            continue

        (
            _ride_id,
            bike,
            user,
            minutes,
            started_at_local,
            date_iso,
            month,
            weekday,
            hour,
            start_station_id,
            start_station_name,
            end_station_id,
        ) = parsed

        quality["valid"] += 1
        miss_start = 1 if start_station_id is None else 0
        miss_end = 1 if end_station_id is None else 0
        if miss_start:
            quality["missing_start_station"] += 1
        if miss_end:
            quality["missing_end_station"] += 1

        if summary is None:
            summary = [1, minutes, 0.0, started_at_local, started_at_local, miss_start, miss_end]
        else:
            _welford_add(summary, minutes)
            if started_at_local < summary[3]:
                summary[3] = started_at_local
            if started_at_local > summary[4]:
                summary[4] = started_at_local
            summary[5] += miss_start
            summary[6] += miss_end

        for key in (
            ("HOUR", hour),
            ("WEEKDAY", weekday),
            ("MONTH", month),
            ("USER", user),
            ("BIKE", bike),
        ):
            st = moments.get(key)
            if st is None:
                moments[key] = [1, minutes, 0.0]
            else:
                _welford_add(st, minutes)

        day_st = days.get(date_iso)
        is_member = 1 if user == "member" else 0
        is_casual = 1 - is_member
        is_electric = 1 if bike == "electric_bike" else 0
        if day_st is None:
            days[date_iso] = [1, minutes, 0.0, is_member, is_casual, is_electric]
        else:
            _welford_add(day_st, minutes)
            day_st[3] += is_member
            day_st[4] += is_casual
            day_st[5] += is_electric

        if start_station_id is not None:
            st_state = stations.get(start_station_id)
            if st_state is None:
                stations[start_station_id] = [1, minutes, 0.0, start_station_name]
            else:
                _welford_add(st_state, minutes)
                if start_station_name and (st_state[3] is None or start_station_name < st_state[3]):
                    st_state[3] = start_station_name

        if buffered >= FLUSH_EVERY:
            flush()

    flush()


if __name__ == "__main__":
    if hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8", errors="replace")
        sys.stdout.reconfigure(encoding="utf-8")
    run_mapper()
