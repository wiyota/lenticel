"""Tells Lenticel which requests no event caused.

A program that starts sends requests of its own, such as the list of its
commands, and its first events may already be there. Lenticel records the
requests of a turn, to answer them again if the turn has to be repeated. Those
others must not be among them, because a repeated turn does not send them.
"""

import re

HEADER = b"lenticel-turn: none\r\n"
_START = re.compile(rb"[A-Z]+ [^\r\n]* HTTP/1\.1\r\n")


def background(data):
    """`data` with the header, if it starts an HTTP request."""
    start = _START.match(data)
    if start is None:
        return data
    return b"".join((start.group(), HEADER, memoryview(data)[start.end() :]))
