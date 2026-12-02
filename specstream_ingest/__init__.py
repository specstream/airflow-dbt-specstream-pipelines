"""Fetch SpecStream ready list rows for a pipeline. Standard library only, so it runs with or without Airflow."""

from .lists import describe, fetch_rows, records

__all__ = ["describe", "fetch_rows", "records"]
