"""Gives a turn the same random values each time it runs.

A program that starts over has to ask for the same things again, or its requests
do not match the ones that were recorded. Libraries put random values into them,
such as the ids of buttons. So a turn draws from a stream that depends on nothing
but its event. All other work gets real randomness.
"""

import functools
import hashlib
import os
import random


class Chance:
    """The random values of one turn."""

    def __init__(self, seed: str) -> None:
        # The runner keeps the seed secret, so nobody else can tell what follows.
        self._seed = bytes.fromhex(seed)
        self._drawn = 0
        self.random = random.Random(self.bytes(32))

    def bytes(self, size: int) -> bytes:
        """The next `size` bytes."""
        stream = hashlib.shake_256(self._seed + self._drawn.to_bytes(8, "big"))
        self._drawn += 1
        return stream.digest(size)


def install(current) -> None:
    """Draws from `current()`, which is None outside of turns."""
    system = os.urandom

    @functools.wraps(system)
    def urandom(size, /):
        chance = current()
        # The system refuses what is not a size.
        if chance is None or not isinstance(size, int) or size < 0:
            return system(size)
        return chance.bytes(size)

    os.urandom = urandom
    # `secrets` and `random.SystemRandom` use this copy.
    random._urandom = urandom

    shared = random._inst
    for name, value in list(vars(random).items()):
        if getattr(value, "__self__", None) is shared:
            setattr(random, name, _of_turn(name, value, current))


def _of_turn(name: str, shared, current):
    """A function of the `random` module that uses the generator of the turn."""

    @functools.wraps(shared)
    def call(*args, **kwargs):
        chance = current()
        method = shared if chance is None else getattr(chance.random, name)
        return method(*args, **kwargs)

    return call
