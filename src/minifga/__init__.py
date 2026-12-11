"""A small fine-grained authorization system built with Feldera."""

from minifga.compiler import KafkaTopic, compile_model
from minifga.model import ModelError

__all__ = ["KafkaTopic", "ModelError", "compile_model"]
