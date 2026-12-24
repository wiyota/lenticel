"""Connects an unmodified Python program to Lenticel. See ../README.md."""

import os

from . import chance, control, redirect, turns


def install() -> None:
    """Applies the LENTICEL_* settings of the environment, if there are any."""
    events = redirect.parse(os.environ.get("LENTICEL_EVENTS", ""))
    routes = redirect.parse(os.environ.get("LENTICEL_ROUTES", ""))
    if events or routes:
        redirect.install(events, routes)
    if address := os.environ.get("LENTICEL_CONTROL"):
        tracker = turns.Turns(os.environ.get("LENTICEL_POLLS", ""))
        tracker.install()
        chance.install(tracker.chance)
        control.attach(address, tracker)
