"""The exception a handler raises to dead-letter its message without a retry, under its historical import path."""
from infsystems.pgbus.bus_model import NoRetryException

__all__ = ["NoRetryException"]
