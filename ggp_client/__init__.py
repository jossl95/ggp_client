"""Index and download datasets from the GGP data API."""
from .client import ApiKeyError, ggpClient

__all__ = ["ggpClient", "ApiKeyError"]
