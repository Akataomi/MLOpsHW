import hashlib
import json
import logging
import math
import os
import re
import tempfile
from datetime import date
from pathlib import Path

import numpy as np

FEATURES = ["age", "tenure_months", "monthly_spend", "support_tickets_30d"]
LIMITS = [(18, 100), (0, 240), (0, 10000), (0, 100)]
ARTIFACTS = Path(os.environ.get("BATCH_ARTIFACTS", "/opt/airflow/include/artifacts"))


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode()


def digest(content):
    return hashlib.sha256(content).hexdigest()


def save(value):
    content = canonical(value)
    sha = digest(content)
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=ARTIFACTS, delete=False) as file:
        file.write(content)
        temporary = Path(file.name)
    temporary.replace(ARTIFACTS / f"{sha}.json")
    return {"sha256": sha}


def read(ref):
    sha = ref["sha256"]
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha):
        raise ValueError("Invalid artifact reference")
    content = (ARTIFACTS / f"{sha}.json").read_bytes()
    if digest(content) != sha:
        raise ValueError("Artifact checksum mismatch")
    return json.loads(content)


def business_date(explicit, interval_start):
    if explicit:
        return date.fromisoformat(explicit).isoformat()
    if interval_start is None:
        raise ValueError("business_date is required without a data interval")
    return interval_start.in_timezone("Europe/Moscow").to_date_string()


def validate_rows(rows, day):
    if not rows:
        raise ValueError("Empty rows")
    seen = set()
    for row in rows:
        customer_id = row["customer_id"]
        if not isinstance(customer_id, str) or not customer_id.strip():
            raise ValueError("Invalid customer_id")
        if customer_id in seen:
            raise ValueError(f"Duplicate customer_id: {customer_id}")
        seen.add(customer_id)
        if row["business_date"] != day:
            raise ValueError(f"Business date mismatch for {customer_id}")
        for feature, (lower, upper) in zip(FEATURES, LIMITS):
            value = row[feature]
            if type(value) not in (int, float) or not math.isfinite(value) or not lower <= value <= upper:
                raise ValueError(f"Invalid {feature} for {customer_id}: {value!r}")
    return rows


def validate_model(model):
    if model["feature_names"] != FEATURES:
        raise ValueError("Feature order mismatch")
    for field in ("mean", "scale", "weights"):
        if len(model[field]) != len(FEATURES):
            raise ValueError("Model dimensions mismatch")
        if any(type(v) not in (int, float) or not math.isfinite(v) for v in model[field]):
            raise ValueError("Invalid model coefficient")
    if any(v <= 0 for v in model["scale"]) or type(model["bias"]) not in (int, float) or not math.isfinite(model["bias"]):
        raise ValueError("Invalid model scale or bias")


def predict(rows, model):
    validate_model(model)
    matrix = np.asarray([[row[name] for name in FEATURES] for row in rows], dtype=np.float64)
    normalized = (matrix - np.asarray(model["mean"])) / np.asarray(model["scale"])
    logits = normalized @ np.asarray(model["weights"]) + model["bias"]
    scores = np.round(1 / (1 + np.exp(-np.clip(logits, -700, 700))), 8)
    return [{"customer_id": row["customer_id"], "score": float(score), "label": int(score >= 0.5)}
            for row, score in zip(rows, scores)]


def infer_batches(rows, model, batch_size):
    if type(batch_size) is not int or not 1 <= batch_size <= 1000:
        raise ValueError("batch_size must be an integer between 1 and 1000")
    predictions = []
    for number, start in enumerate(range(0, len(rows), batch_size), start=1):
        batch = rows[start:start + batch_size]
        logging.getLogger(__name__).info("Batch %d: size=%d", number, len(batch))
        predictions.extend(predict(batch, model))
    return predictions


def validate_predictions(predictions, expected_ids):
    if len(predictions) != len(expected_ids):
        raise ValueError("Prediction count mismatch")
    seen = set()
    for prediction in predictions:
        customer_id = prediction.get("customer_id")
        if not isinstance(customer_id, str) or not customer_id.strip() or customer_id in seen:
            raise ValueError("Invalid or duplicate prediction customer_id")
        seen.add(customer_id)
        score = prediction.get("score")
        if type(score) not in (int, float) or not math.isfinite(score) or not 0 <= score <= 1:
            raise ValueError(f"Invalid score for {customer_id}")
        label = prediction.get("label")
        if type(label) is not int or label not in (0, 1) or label != int(score >= 0.5):
            raise ValueError(f"Invalid label for {customer_id}")
    if seen != set(expected_ids):
        raise ValueError("Prediction customer_ids mismatch")


def replace_day(conn, day, model_version, predictions):
    if not predictions:
        raise ValueError("Empty predictions")
    with conn.transaction(), conn.cursor() as cursor:
        cursor.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (day + ":" + model_version,),
        )
        cursor.execute(
            "DELETE FROM predictions WHERE business_date = %s AND model_version = %s",
            (day, model_version),
        )
        cursor.executemany(
            "INSERT INTO predictions (business_date, model_version, customer_id, score, label) "
            "VALUES (%s, %s, %s, %s, %s)",
            [(day, model_version, row["customer_id"], row["score"], row["label"])
             for row in predictions],
        )
