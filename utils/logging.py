import logging
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path

LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)

APP_LOG_FILE = LOG_DIR / "app.log"
WORKER_LOG_FILE = LOG_DIR / "worker.log"


LOG_FORMAT = (
    "[%(asctime)s] "
    "[%(levelname)s] "
    "[%(name)s] "
    "%(message)s"
)

formatter = logging.Formatter(
    LOG_FORMAT,
    datefmt="%Y-%m-%d %H:%M:%S",
)


def _create_handler(file_path: Path, level=logging.INFO):
    handler = RotatingFileHandler(
        file_path,
        maxBytes=5 * 1024 * 1024,  # 5MB
        backupCount=5
    )
    handler.setLevel(level)
    handler.setFormatter(formatter)
    return handler


def _create_console_handler(level=logging.INFO):
    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(level)
    handler.setFormatter(formatter)
    return handler


def get_logger(name: str, *, worker: bool = False) -> logging.Logger:
    """
    Returns a configured logger.

    worker=True  -> logs to worker.log
    worker=False -> logs to app.log
    """

    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)

    # Prevent duplicate handlers
    if logger.handlers:
        return logger

    # Console
    # logger.addHandler(_create_console_handler())

    # File
    if worker:
        logger.addHandler(_create_handler(WORKER_LOG_FILE))
    else:
        logger.addHandler(_create_handler(APP_LOG_FILE))

    logger.propagate = False
    return logger
