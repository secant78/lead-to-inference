"""
SageMaker inference entry point.

Loaded by the SageMaker container as SAGEMAKER_PROGRAM=inference.py.
Implements the four hooks SageMaker calls during batch transform:
  model_fn     — load the model artifact from /opt/ml/model
  input_fn     — deserialise incoming CSV rows
  predict_fn   — run inference
  output_fn    — serialise predictions back to CSV
"""

from __future__ import annotations

import io
import json
import logging
import os
import pickle

import numpy as np
import pandas as pd

log = logging.getLogger(__name__)

FEATURE_COLUMNS = [
    "age",
    "page_views",
    "email_opens",
    "form_submissions",
    "demo_requested",
    "trial_started",
    "engagement_score",
    "days_since_created",
]


def model_fn(model_dir: str):
    """Load serialised model from /opt/ml/model/model.pkl."""
    model_path = os.path.join(model_dir, "model.pkl")
    with open(model_path, "rb") as f:
        model = pickle.load(f)
    log.info("Model loaded from %s", model_path)
    return model


def input_fn(request_body: str, content_type: str = "text/csv"):
    """Parse CSV input into a pandas DataFrame."""
    if content_type != "text/csv":
        raise ValueError(f"Unsupported content type: {content_type}")

    df = pd.read_csv(io.StringIO(request_body), header=None)

    if df.shape[1] == len(FEATURE_COLUMNS) + 1:
        # First column is lead_id — keep it for passthrough in output
        df.columns = ["lead_id"] + FEATURE_COLUMNS
    elif df.shape[1] == len(FEATURE_COLUMNS):
        df.columns = FEATURE_COLUMNS
    else:
        raise ValueError(
            f"Expected {len(FEATURE_COLUMNS)} feature columns, got {df.shape[1]}"
        )

    return df


def predict_fn(input_data: pd.DataFrame, model):
    """Run inference. Returns probability of conversion for each lead."""
    features = input_data[FEATURE_COLUMNS].fillna(0).values.astype(np.float32)

    proba = model.predict_proba(features)[:, 1]  # probability of class=1 (converted)
    pred  = (proba >= 0.5).astype(int)

    result = input_data.copy()
    result["conversion_probability"] = proba.round(4)
    result["predicted_converted"]    = pred
    result["score_band"] = pd.cut(
        proba,
        bins=[0, 0.3, 0.6, 1.0],
        labels=["low", "medium", "high"],
        include_lowest=True,
    )
    return result


def output_fn(prediction: pd.DataFrame, accept: str = "text/csv") -> str:
    """Serialise predictions to CSV for S3 output."""
    output_cols = ["lead_id", "conversion_probability", "predicted_converted", "score_band"]
    available = [c for c in output_cols if c in prediction.columns]
    return prediction[available].to_csv(index=False)
