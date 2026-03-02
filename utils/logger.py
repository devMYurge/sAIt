"""
utils/logger.py
───────────────
Centralised Rich logger. Import `log` into any script for
consistent, coloured terminal output across the pipeline.
"""

from rich.console import Console
from rich.logging import RichHandler
import logging

console = Console()

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    handlers=[RichHandler(console=console, rich_tracebacks=True)],
)

log = logging.getLogger("satellite_warehouse")
