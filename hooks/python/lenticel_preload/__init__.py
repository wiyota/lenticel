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
        serves = os.environ.get("LENTICEL_SERVES")
        polls = os.environ.get("LENTICEL_POLLS", "")
        tracker = turns.Turns(polls, int(serves) if serves else None)
        tracker.install()
        chance.install(tracker.chance)
        control.attach(address, tracker)
