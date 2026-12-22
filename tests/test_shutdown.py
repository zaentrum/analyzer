"""The process's end: what the consumer still needs stays until it is done."""

from __future__ import annotations

import threading

import pytest

from analyzer import main
from analyzer.katalog import KatalogClient


def test_the_catalog_client_stays_open_while_the_consumer_ends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A title in hand at the stop still has its segments to write: with the
    # client closed under it, it was reported failed and committed.
    closed: list[bool] = []

    def consumer(*, client: KatalogClient, stop: threading.Event, **_kwargs: object) -> None:
        stop.wait(5)
        threading.Event().wait(0.2)
        closed.append(client._http.is_closed)

    for name, value in {"KATALOG_API_URL": "http://catalog.test",
                        "OIDC_TOKEN_URL": "http://catalog.test/token",
                        "OIDC_CLIENT_ID": "worker", "OIDC_CLIENT_SECRET": "not-a-secret",
                        "PICTURE_AREA": "false", "PICTURE_BACKFILL": "false",
                        "CHAPTER_BACKFILL": "false", "CAPTIONS_BACKFILL": "false"}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(main, "run_event_consumer", consumer)
    monkeypatch.setattr(main, "_configure_logging", lambda: None)
    monkeypatch.setattr(main.signal, "signal", lambda *a: None)
    monkeypatch.setattr(main.uvicorn, "run", lambda *a, **k: None)
    assert main.main() == 0
    assert closed == [False]
