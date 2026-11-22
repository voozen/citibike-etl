#!/usr/bin/env python3
import json
import sys


def merge_welford(a: list, b: list) -> tuple[int, float, float]:
    n_a, mean_a, m2_a = a[0], a[1], a[2]
    n_b, mean_b, m2_b = b[0], b[1], b[2]
    if n_a == 0:
        return n_b, mean_b, m2_b
    if n_b == 0:
        return n_a, mean_a, m2_a
    n = n_a + n_b
    delta = mean_b - mean_a
    mean = mean_a + delta * (n_b / n)
    m2 = m2_a + m2_b + delta * delta * (n_a * n_b / n)
    return n, mean, m2


def merge_states(category: str, acc, incoming):
    if acc is None:
        return incoming
    if category == "QUALITY":
        return acc + incoming
    if category in {"HOUR", "WEEKDAY", "MONTH", "USER", "BIKE"}:
        n, mean, m2 = merge_welford(acc, incoming)
        return [n, mean, m2]
    if category == "SUMMARY":
        n, mean, m2 = merge_welford(acc, incoming)
        min_start = acc[3] if acc[3] <= incoming[3] else incoming[3]
        max_start = acc[4] if acc[4] >= incoming[4] else incoming[4]
        return [n, mean, m2, min_start, max_start, acc[5] + incoming[5], acc[6] + incoming[6]]
    if category == "DAY":
        n, mean, m2 = merge_welford(acc, incoming)
        return [n, mean, m2, acc[3] + incoming[3], acc[4] + incoming[4], acc[5] + incoming[5]]
    if category == "STATION":
        n, mean, m2 = merge_welford(acc, incoming)
        name_a, name_b = acc[3], incoming[3]
        if name_a and name_b:
            name = name_a if name_a <= name_b else name_b
        else:
            name = name_a or name_b
        return [n, mean, m2, name]
    raise ValueError(f"Nieznana kategoria klucza MapReduce: {category}")


def run_reducer(instream=None, outstream=None):
    instream = instream or sys.stdin
    outstream = outstream or sys.stdout

    current_key = None
    current_cat = None
    acc = None

    for raw_line in instream:
        line = raw_line.rstrip("\r\n")
        if not line or "\t" not in line:
            continue
        key, raw_payload = line.split("\t", 1)
        payload = json.loads(raw_payload)
        if key != current_key:
            if current_key is not None:
                outstream.write(
                    f"{current_key}\t{json.dumps(acc, ensure_ascii=False, separators=(',', ':'))}\n"
                )
            current_key = key
            current_cat = key.split("|", 1)[0]
            acc = payload
        else:
            acc = merge_states(current_cat, acc, payload)

    if current_key is not None:
        outstream.write(
            f"{current_key}\t{json.dumps(acc, ensure_ascii=False, separators=(',', ':'))}\n"
        )


if __name__ == "__main__":
    if hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8", errors="replace")
        sys.stdout.reconfigure(encoding="utf-8")
    run_reducer()
