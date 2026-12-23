"""The program's end of the control protocol in ../../node/README.md."""

import os
import signal
import socket
import threading

from . import turns


def attach(address: str, tracker: turns.Turns) -> None:
    """Connects to the runner and answers it from a thread of its own."""
    host, _, port = address.rpartition(":")
    connection = socket.create_connection((host, int(port)))
    connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def say(line: str) -> None:
        try:
            connection.sendall(f"{line}\n".encode())
        except OSError:
            pass  # The reader notices that the runner is gone.

    def serve() -> None:
        try:
            for line in connection.makefile("r", encoding="utf-8"):
                verb, _, turn = line.strip().partition(" ")
                if verb == "begin":
                    tracker.begin(turn)
                    say(f"begun {turn}")
                elif verb == "wait":
                    tracker.when_idle(turn, lambda turn=turn: say(f"idle {turn}"))
        except OSError:
            pass
        # Without the runner nothing this program does can be recorded, and a
        # new one will be started for the same work.
        os.kill(os.getpid(), signal.SIGKILL)

    threading.Thread(target=serve, name="lenticel-control", daemon=True).start()
