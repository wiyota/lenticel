"""Runs small programs with the preload. Needs nothing but the standard library."""

import http.server
import os
import queue
import socket
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path

HOOK = Path(__file__).parent.parent


def start(source: str, stdin=None, **env: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-c", source],
        env={**os.environ, "PYTHONPATH": str(HOOK), "no_proxy": "*", **env},
        stdin=stdin,
        stdout=subprocess.PIPE,
        text=True,
    )


def listen() -> tuple[socket.socket, str]:
    listener = socket.create_server(("127.0.0.1", 0))
    listener.settimeout(20)
    return listener, f"127.0.0.1:{listener.getsockname()[1]}"


class Echo(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        body = f"{self.headers['host']}{self.path}".encode()
        self.send_response(200)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


class Redirect(unittest.TestCase):
    def test_every_way_to_connect_reaches_lenticel(self):
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Echo)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        address = f"127.0.0.1:{server.server_port}"
        program = start(
            """
import asyncio, http.client, ssl, urllib.request
print(urllib.request.urlopen('https://api.example.com/urllib').read().decode())
print(urllib.request.urlopen('http://example.org/plain').read().decode())
client = http.client.HTTPSConnection('api.example.com')
client.request('GET', '/client')
print(client.getresponse().read().decode())
async def main():
    reader, writer = await asyncio.open_connection('api.example.com', 443, ssl=ssl.create_default_context())
    writer.write(b'GET /asyncio HTTP/1.1\\r\\nhost: streams\\r\\nconnection: close\\r\\n\\r\\n')
    print((await reader.read()).decode().rpartition('\\r\\n')[2])
asyncio.run(main())
""",
            LENTICEL_ROUTES=f"*.example.com={address},example.org={address}",
        )
        output, _ = program.communicate(timeout=30)
        wanted = [
            "api.example.com/urllib",
            "example.org/plain",
            "api.example.com/client",
            "streams/asyncio",
        ]
        self.assertEqual(output.splitlines(), wanted)


class Origin(unittest.TestCase):
    def test_a_request_says_if_no_event_caused_it(self):
        events, events_at = listen()
        service, service_at = listen()
        control, control_at = listen()
        program = start(
            r"""
import asyncio, http.client
busy = False
async def ask(who):
    reader, writer = await asyncio.open_connection('api.example.com', 443, ssl=True)
    writer.write(f'POST /{who} HTTP/1.1\r\nhost: x\r\n'.encode())
    writer.write(b'content-length: 0\r\n\r\n')
    await reader.read()
def ask_from_thread():
    http.client.HTTPSConnection('api.example.com').request('GET', '/thread')
async def start_up():
    while not busy:
        await asyncio.sleep(0.01)
    await ask('start-up')
async def main():
    global busy
    keep = asyncio.create_task(start_up())
    reader, writer = await asyncio.open_connection('events.example.com', 80)
    await reader.readline()
    busy = True
    await ask('turn')
    await asyncio.to_thread(ask_from_thread)
    await keep
asyncio.run(main())
""",
            LENTICEL_EVENTS=f"events.example.com={events_at}",
            LENTICEL_ROUTES=f"api.example.com={service_at}",
            LENTICEL_CONTROL=control_at,
        )
        self.addCleanup(program.stdout.close)
        self.addCleanup(program.wait)
        self.addCleanup(program.kill)
        runner, source = control.accept()[0], events.accept()[0]
        for item in (events, service, control, runner, source):
            self.addCleanup(item.close)
        runner.sendall(b"begin 1\n")
        self.assertEqual(runner.recv(100), b"begun 1\n")
        source.sendall(b"event\n")
        marked = {}
        for _ in range(3):
            connection = service.accept()[0]
            connection.settimeout(20)
            head = b""
            while b"\r\n\r\n" not in head:
                head += connection.recv(1000)
            connection.close()
            path = head.split()[1].decode()
            marked[path] = b"\r\nlenticel-turn: none\r\n" in head
        self.assertEqual(marked, {"/start-up": True, "/turn": False, "/thread": False})


class TurnEnds(unittest.TestCase):
    def setUp(self):
        events, events_at = listen()
        control, control_at = listen()
        self.program = start(
            """
import asyncio, os, random, secrets, uuid
async def child(name):
    await asyncio.sleep(0.1)
    print('child', name, flush=True)
async def handle(name):
    loop = asyncio.get_running_loop()
    loop.call_later(60, print, 'a timeout that is never reached')
    await asyncio.sleep(0.05)
    asyncio.create_task(child(name))
    print('handled', name, flush=True)
async def ask():
    global answer
    answer = asyncio.get_running_loop().create_future()
    print('answered', await answer, flush=True)
async def fetch(port):
    reader, writer = await asyncio.open_connection('127.0.0.1', port)
    writer.write(b'question')
    print('fetched', (await reader.read(1)).decode(), flush=True)
async def background():
    while True:
        await asyncio.sleep(0.01)
        values()
def values():
    return random.random(), random.choice(range(10**9)), random.gauss(), os.urandom(4), secrets.token_hex(4), uuid.uuid4()
async def draw():
    first = values()
    await asyncio.sleep(0.1)
    print(first, values(), flush=True)
async def main():
    keep = asyncio.create_task(background())
    reader, writer = await asyncio.open_connection('events.example.com', 80)
    while line := await reader.readline():
        if line == b'ask\\n':
            asyncio.create_task(ask())
        elif line == b'answer\\n':
            answer.set_result('it')
        elif line.startswith(b'fetch '):
            asyncio.create_task(fetch(int(line.split()[1])))
        elif line == b'inline\\n':
            for _ in range(5):
                await asyncio.sleep(0)
                await asyncio.sleep(0.02)
            await asyncio.sleep(0)
        elif line == b'draw\\n':
            asyncio.create_task(draw())
        elif line != b'nothing\\n':
            asyncio.create_task(handle(line.decode().strip()))
asyncio.run(main())
""",
            LENTICEL_EVENTS=f"events.example.com={events_at}",
            LENTICEL_CONTROL=control_at,
        )
        self.addCleanup(self.program.stdout.close)
        self.addCleanup(self.program.wait)
        self.addCleanup(self.program.kill)
        self.runner = control.accept()[0]
        self.source = events.accept()[0]
        self.reports = self.runner.makefile("r")
        for item in (events, control, self.runner, self.source, self.reports):
            self.addCleanup(item.close)
        self.runner.settimeout(20)

    def turn(self, name: str, event: str) -> float:
        """Runs one turn and returns how long the runner had to wait for its end.

        The seed can follow the name.
        """
        self.runner.sendall(f"begin {name}\n".encode())
        name = name.split()[0]
        self.assertEqual(self.reports.readline(), f"begun {name}\n")
        self.source.sendall(f"{event}\n".encode())
        time.sleep(0.02)
        start = time.monotonic()
        self.runner.sendall(f"wait {name}\n".encode())
        self.assertEqual(self.reports.readline(), f"idle {name}\n")
        return time.monotonic() - start

    def test_a_turn_lasts_until_its_tasks_are_over(self):
        for name in ("1", "2"):
            self.assertGreater(self.turn(name, name), 0.1)
            printed = [self.program.stdout.readline().strip() for _ in range(2)]
            self.assertEqual(printed, [f"handled {name}", f"child {name}"])
        self.assertLess(self.turn("3", "nothing"), 0.05)
        self.runner.sendall(b"wait 3\n")
        self.assertEqual(self.reports.readline(), "idle 3\n", "asked again")

    def test_the_task_that_reads_events_may_handle_them_itself(self):
        for name in ("1", "2"):
            self.assertGreater(self.turn(name, "inline"), 0.06)
        self.assertLess(self.turn("3", "nothing"), 0.05)

    def test_a_handler_may_wait_for_another_event(self):
        self.turn("1", "ask")
        self.turn("2", "answer")
        self.assertEqual(self.program.stdout.readline(), "answered it\n")
        self.assertLess(self.turn("3", "nothing"), 0.05)

    def test_a_turn_lasts_until_a_slow_service_answers(self):
        service, address = listen()
        self.addCleanup(service.close)

        def answer():
            connection = service.accept()[0]
            time.sleep(1.5)
            connection.sendall(b"!")
            connection.close()

        threading.Thread(target=answer, daemon=True).start()
        port = address.rpartition(":")[2]
        self.assertGreater(self.turn("1", f"fetch {port}"), 1.4)
        self.assertEqual(self.program.stdout.readline(), "fetched !\n")

    def draw(self, turn: str) -> str:
        self.turn(turn, "draw")
        return self.program.stdout.readline()

    def test_an_event_draws_the_same_random_values_again(self):
        first = self.draw(f"1 {'01' * 32}")
        self.assertNotEqual(self.draw(f"2 {'02' * 32}"), first)
        self.assertEqual(self.draw(f"3 {'01' * 32}"), first)
        self.assertNotEqual(self.draw("4"), self.draw("5"))

    def test_the_program_dies_with_the_runner(self):
        self.reports.close()
        self.runner.shutdown(socket.SHUT_RDWR)
        self.runner.close()
        self.assertEqual(self.program.wait(timeout=20), -9)


class Served(unittest.TestCase):
    """A program that takes jobs with a server of its own."""

    def test_a_job_is_a_turn(self):
        service, service_at = listen()
        control, control_at = listen()
        free, address = listen()
        port = address.rpartition(":")[2]
        free.close()
        program = start(
            r"""
import asyncio, os, sys, uuid
async def ask(path):
    reader, writer = await asyncio.open_connection('api.example.com', 443, ssl=True)
    writer.write(f'POST /{path} HTTP/1.1\r\nhost: x\r\ncontent-length: 0\r\n\r\n'.encode())
    answer = await reader.readline()
    writer.close()
def directly(coro):
    # As libraries do that support Python without `create_task(eager_start=True)`.
    options = {'eager_start': True} if sys.version_info >= (3, 12) else {}
    return asyncio.Task(coro, loop=asyncio.get_running_loop(), **options)
async def late(job):
    await asyncio.sleep(0.2)
    await ask(f'late/{job}')
async def handle(reader, writer):
    job = (await reader.readline()).decode().strip()
    await directly(ask(f'first/{job}'))
    global keep
    keep = asyncio.create_task(late(job))
    writer.write(f'{job} {uuid.uuid4()}'.encode())
    writer.close()
async def serve(reader, writer):
    await directly(handle(reader, writer))
async def main():
    await ask('start')
    async with await asyncio.start_server(serve, '127.0.0.1', os.environ['PORT']) as server:
        await server.serve_forever()
asyncio.run(main())
""",
            LENTICEL_ROUTES=f"api.example.com={service_at}",
            LENTICEL_CONTROL=control_at,
            LENTICEL_SERVES=port,
            PORT=port,
        )
        self.addCleanup(program.stdout.close)
        self.addCleanup(program.wait)
        self.addCleanup(program.kill)
        asked: "queue.Queue[tuple[str, str]]" = queue.Queue()

        def accept():
            while True:
                try:
                    connection = service.accept()[0]
                except OSError:
                    return
                with connection, connection.makefile("rb") as lines:
                    path = lines.readline().split()[1].decode()
                    headers = b"".join(iter(lines.readline, b"\r\n"))
                    asked.put((path, "none" if b"lenticel-turn: none" in headers else "turn"))
                    connection.sendall(b"ok\r\n")

        threading.Thread(target=accept, daemon=True).start()
        runner = control.accept()[0]
        runner.settimeout(20)
        reports = runner.makefile("r")
        for item in (service, control, runner, reports):
            self.addCleanup(item.close)

        def hand(job: str) -> str:
            while True:
                try:
                    connection = socket.create_connection(("127.0.0.1", int(port)))
                except ConnectionRefusedError:
                    time.sleep(0.02)
                    continue
                with connection:
                    connection.sendall(f"{job}\n".encode())
                    return b"".join(iter(lambda: connection.recv(99), b"")).decode()

        self.assertEqual(asked.get(timeout=20), ("/start", "none"))
        replies = []
        for turn, job in enumerate(("a", "a", "b")):
            seed = {"a": "01", "b": "02"}[job] * 32
            runner.sendall(f"begin {turn} {seed}\n".encode())
            self.assertEqual(reports.readline(), f"begun {turn}\n")
            replies.append(hand(job))
            start_of_wait = time.monotonic()
            runner.sendall(f"wait {turn}\n".encode())
            self.assertEqual(reports.readline(), f"idle {turn}\n")
            self.assertLess(time.monotonic() - start_of_wait, 0.9, "nothing is left to wait for")
            self.assertEqual(asked.get_nowait(), (f"/first/{job}", "turn"))
            self.assertEqual(asked.get_nowait(), (f"/late/{job}", "turn"))
        self.assertEqual(replies[1], replies[0], "the same random values")
        self.assertNotEqual(replies[2][1:], replies[0][1:])


class Polled(unittest.TestCase):
    """A program that asks for its events again and again, on a connection that it keeps."""

    def test_a_turn_is_what_the_answer_with_its_event_caused(self):
        service, service_at = listen()
        control, control_at = listen()
        program = start(
            r"""
import asyncio
async def connect():
    return await asyncio.open_connection('api.example.com', 443, ssl=True)
async def ask(connection, path):
    reader, writer = connection
    writer.write(f'POST /{path} HTTP/1.1\r\nhost: x\r\ncontent-length: 0\r\n\r\n'.encode())
    return (await reader.readline()).decode().strip()
async def later(event):
    await asyncio.sleep(0.2)
    asyncio.create_task(last(event))
async def last(event):
    await ask(await connect(), f'last/{event}')
async def handle(event):
    await ask(await connect(), f'first/{event}')
    asyncio.create_task(later(event))
async def main():
    connection = await connect()
    while True:
        # As libraries do that time each request out.
        event = await asyncio.create_task(ask(connection, 'poll?timeout=9'))
        if event != 'nothing':
            keep = asyncio.create_task(handle(event))
asyncio.run(main())
""",
            LENTICEL_ROUTES=f"api.example.com={service_at}",
            LENTICEL_CONTROL=control_at,
            LENTICEL_POLLS="/poll",
        )
        self.addCleanup(program.stdout.close)
        self.addCleanup(program.wait)
        self.addCleanup(program.kill)
        asked, polls = [], queue.Queue()

        def serve(connection):
            with connection, connection.makefile("rb") as lines:
                while line := lines.readline():
                    head = [line]
                    while (line := lines.readline()).strip():
                        head.append(line)
                    path = head[0].split()[1].decode()
                    if path.startswith("/poll"):
                        polls.put(connection)
                        continue
                    asked.append((path, b"lenticel-turn: none\r\n" in head))
                    time.sleep(0.05)
                    connection.sendall(b"done\n")

        def accept():
            while True:
                try:
                    connection = service.accept()[0]
                except OSError:
                    return
                threading.Thread(target=serve, args=[connection], daemon=True).start()

        threading.Thread(target=accept, daemon=True).start()
        runner = control.accept()[0]
        reports = runner.makefile("r")
        for item in (service, control, runner, reports):
            self.addCleanup(item.close)
        runner.settimeout(20)
        for name in ("1", "2", "3"):
            poll = polls.get(timeout=20)
            runner.sendall(f"begin {name}\n".encode())
            self.assertEqual(reports.readline(), f"begun {name}\n")
            poll.sendall(f"{name}\n".encode())
            polls.get(timeout=20).sendall(b"nothing\n")
            polls.put(polls.get(timeout=20))
            begin = time.monotonic()
            runner.sendall(f"wait {name}\n".encode())
            self.assertEqual(reports.readline(), f"idle {name}\n")
            self.assertLess(time.monotonic() - begin, 0.9, "without PATIENCE")
            wanted = [(f"/first/{name}", False), (f"/last/{name}", False)]
            self.assertEqual(asked, wanted)
            asked.clear()

    def test_a_program_without_asyncio_draws_the_same_random_values_again(self):
        control, control_at = listen()
        self.addCleanup(control.close)
        program = start(
            "import random\nwhile True:\n    input()\n    print(random.random(), flush=True)",
            subprocess.PIPE,
            LENTICEL_CONTROL=control_at,
            LENTICEL_POLLS="/poll",
        )
        self.addCleanup(program.stdin.close)
        self.addCleanup(program.stdout.close)
        self.addCleanup(program.wait)
        self.addCleanup(program.kill)
        runner = control.accept()[0]
        reports = runner.makefile("r")
        self.addCleanup(runner.close)
        self.addCleanup(reports.close)
        drawn = []
        for name, seed in ((1, "01"), (2, "02"), (3, "01")):
            runner.sendall(f"begin {name} {seed * 32}\n".encode())
            self.assertEqual(reports.readline(), f"begun {name}\n")
            program.stdin.write("\n")
            program.stdin.flush()
            drawn.append(program.stdout.readline())
        self.assertNotEqual(drawn[0], drawn[1])
        self.assertEqual(drawn[0], drawn[2])


if __name__ == "__main__":
    unittest.main()
