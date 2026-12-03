"""Uvicorn entry point."""

from __future__ import annotations

import uvicorn

from ai_analyst.config import Settings
from ai_analyst.factory import create_app

app = create_app(Settings())


def run() -> None:
    uvicorn.run(
        "ai_analyst.main:app",
        host="127.0.0.1",
        port=8080,
        log_level="info",
    )


if __name__ == "__main__":
    run()
