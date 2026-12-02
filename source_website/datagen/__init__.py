"""
datagen — synthetic Finacle source data for the batch and streaming pipelines.

Standard library only, so it can be imported both by the Streamlit website
and by Databricks notebook 00 (no extra installs on serverless).
"""

from .batch import DayOutput, build_day  # noqa: F401
from .config import (  # noqa: F401
    BATCH_PRESETS,
    CONTROL_PATH,
    STREAM_PRESETS,
    default_config,
    from_json,
    to_json,
    validate_config,
)
from .stream import StreamGenerator  # noqa: F401

__version__ = "0.1.0"
