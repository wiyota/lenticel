"""Sends connections for chosen hosts to Lenticel, whatever library opens them.

A routed host resolves to a loopback address of its own. Connecting to that
address, on any port, goes to Lenticel instead. TLS for a routed host does
nothing: Lenticel speaks TLS to the real host itself.
"""

import socket
import ssl
import weakref
from dataclasses import dataclass

from .imports import after_import


@dataclass(frozen=True)
class Route:
    """Connections for one host, or for all hosts below it."""

    host: str
    address: tuple[str, int]

    def matches(self, asked: str) -> bool:
        if self.host.startswith("*."):
            return asked.endswith(self.host[1:])
        return asked == self.host


def parse(text: str) -> list[Route]:
    """Reads "host=address:port,*.suffix=address:port"."""
    routes = []
    for route in filter(None, text.split(",")):
        host, _, address = route.strip().partition("=")
        ip, _, port = address.rpartition(":")
        if not host or not ip or not port.isdigit():
            raise ValueError(f"lenticel: unreadable route {route!r}")
        routes.append(Route(host.lower(), (ip, int(port))))
    return routes


_event_sockets: "weakref.WeakSet[socket.socket]" = weakref.WeakSet()
_routed_sockets: "weakref.WeakSet[socket.socket]" = weakref.WeakSet()


def is_event_socket(sock: object) -> bool:
    """Whether `sock` is a connection that brings events."""
    # A transport may hold the socket in a wrapper.
    return getattr(sock, "_sock", sock) in _event_sockets


def follow_accepted(sock: socket.socket, port: int) -> bool:
    """Has `sock` count as a connection that brings events if the server at `port` accepted it."""
    try:
        is_accepted = sock.getsockname()[1:2] == (port,)
    except OSError:
        return False
    if is_accepted:
        _event_sockets.add(sock)
    return is_accepted


def is_routed_socket(sock: object) -> bool:
    """Whether `sock` is a connection for requests that goes to Lenticel."""
    return getattr(sock, "_sock", sock) in _routed_sockets


class _PlainObject:
    """Stands in for ssl.SSLObject and passes bytes through."""

    def __init__(self, incoming, outgoing, server_hostname, session_context):
        self._incoming = incoming
        self._outgoing = outgoing
        self.server_hostname = server_hostname
        self.context = session_context
        self.server_side = False
        self.session = None
        self.session_reused = False

    def do_handshake(self):
        pass

    def read(self, size=1024, buffer=None):
        data = self._incoming.read(size)
        if not data and not self._incoming.eof:
            raise ssl.SSLWantReadError(ssl.SSL_ERROR_WANT_READ, "no data yet")
        if buffer is None:
            return data
        buffer[: len(data)] = data
        return len(data)

    def write(self, data):
        return self._outgoing.write(data)

    def unwrap(self):
        pass

    def pending(self):
        return self._incoming.pending

    def getpeercert(self, binary_form=False):
        return b"" if binary_form else {}

    def selected_alpn_protocol(self):
        return None

    def cipher(self):
        return ("TLS_AES_256_GCM_SHA384", "TLSv1.3", 256)

    def shared_ciphers(self):
        return None

    def compression(self):
        return None

    def version(self):
        return "TLSv1.3"

    def get_channel_binding(self, cb_type="tls-unique"):
        return None


def _answer_literally(resolver, stand_in) -> None:
    """Has aiodns, which asks DNS servers itself, look up addresses for routed hosts."""
    for name in ("getaddrinfo", "gethostbyname"):
        if (resolve := getattr(resolver, name, None)) is not None:
            setattr(
                resolver,
                name,
                lambda self, host, *args, _resolve=resolve, **kwargs: _resolve(
                    self, stand_in(host) or host, *args, **kwargs
                ),
            )


def install(events: list[Route], routes: list[Route]) -> None:
    """Redirects `routes` and `events`, and remembers the sockets of the latter."""
    ordered = [(route, True) for route in events] + [(route, False) for route in routes]
    # 127.0.0.0/8 is all loopback, so these addresses never reach a network.
    stand_ins = {f"127.76.84.{index}": entry for index, entry in enumerate(ordered, 1)}

    def stand_in(host):
        if isinstance(host, bytes):
            host = host.decode("ascii", "replace")
        if not isinstance(host, str):
            return None
        asked = host.lower().rstrip(".")
        return next((ip for ip, (route, _) in stand_ins.items() if route.matches(asked)), None)

    resolve = socket.getaddrinfo

    def getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
        if ip := stand_in(host):
            host, family = ip, socket.AF_INET
        return resolve(host, port, family, type, proto, flags)

    class Socket(socket.socket):
        """A socket that reaches Lenticel through the stand-in addresses."""

        __slots__ = ()

        def _target(self, address):
            host = address[0] if isinstance(address, tuple) else None
            ip = host if host in stand_ins else stand_in(host)
            if ip is None:
                return address
            route, is_events = stand_ins[ip]
            (_event_sockets if is_events else _routed_sockets).add(self)
            return route.address

        def connect(self, address):
            return super().connect(self._target(address))

        def connect_ex(self, address):
            return super().connect_ex(self._target(address))

    wrap_socket = ssl.SSLContext.wrap_socket
    wrap_bio = ssl.SSLContext.wrap_bio

    def plain_socket(self, sock, server_side=False, *args, server_hostname=None, **kwargs):
        if server_side or stand_in(server_hostname) is None:
            return wrap_socket(
                self, sock, server_side, *args, server_hostname=server_hostname, **kwargs
            )
        return _PlainSocket(sock, server_hostname, self)

    def plain_bio(self, incoming, outgoing, server_side=False, server_hostname=None, session=None):
        if server_side or stand_in(server_hostname) is None:
            return wrap_bio(self, incoming, outgoing, server_side, server_hostname, session)
        return _PlainObject(incoming, outgoing, server_hostname, self)

    class _PlainSocket(Socket):
        """Stands in for ssl.SSLSocket on the connection of `sock`."""

        __slots__ = ("server_hostname", "context", "__dict__")

        def __init__(self, sock, server_hostname, context):
            timeout = sock.gettimeout()
            super().__init__(sock.family, sock.type, sock.proto, fileno=sock.detach())
            self.settimeout(timeout)
            self.server_hostname = server_hostname
            self.context = context

        read = socket.socket.recv
        write = socket.socket.send
        do_handshake = _PlainObject.do_handshake
        getpeercert = _PlainObject.getpeercert
        selected_alpn_protocol = _PlainObject.selected_alpn_protocol
        cipher = _PlainObject.cipher
        version = _PlainObject.version

        def pending(self):
            return 0

        def unwrap(self):
            return self

    socket.getaddrinfo = getaddrinfo
    after_import("aiodns", lambda module: _answer_literally(module.DNSResolver, stand_in))
    socket.socket = Socket
    ssl.SSLContext.wrap_socket = plain_socket
    ssl.SSLContext.wrap_bio = plain_bio
