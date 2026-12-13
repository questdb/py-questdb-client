import json
import socket
import select
import re
import http.server as hs
import socketserver
import threading
import time
import struct

NON_ESCAPED_NEW_LINE_RE = re.compile(rb'(?<!\\)\n')

class Server:
    def __init__(self):
        self._sock = None
        self._client_sock = None
        self.msgs = []

    def __enter__(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(('', 0))
        self._sock.listen()
        self.port = self._sock.getsockname()[1]
        return self

    def accept(self):
        self._client_sock = self._sock.accept()[0]
        self._client_sock.setblocking(False)

    def recv(self, wait_timeout_sec=0.1):
        if not select.select([self._client_sock], [], [], wait_timeout_sec)[0]:
            return []

        buf = b''
        while True:
            # Block for *some* data.
            res =  select.select([self._client_sock], [], [], 1.0)
            new_data = self._client_sock.recv(1024)
            if not new_data:
                return []
            buf += new_data
            if len(buf) < 2:
                continue
            if (buf[-1] == ord('\n')) and (buf[-2] != ord('\\')):
                break

        self.last_buf = buf
        new_msgs = []
        head = 0
        index = 0

        while index < len(buf):
            if index < len(buf) - 1 and buf[index] == ord('=') and buf[index + 1] == ord('='):
                new_index = self._parse_binary_data(buf, index)
                if new_index > len(buf):
                    break
                index = new_index
                continue

            if index > 0 and buf[index] == ord('\n') and buf[index - 1] != ord('\\'):
                new_msgs.append(buf[head:index])
                head = index + 1

            index += 1

        self.msgs.extend(new_msgs)
        return new_msgs

    def _parse_binary_data(self, buf, index):
        if buf[index] != ord('=') or index + 1 >= len(buf) or buf[index + 1] != ord('='):
            return index

        index += 2  # skip "=="
        if index >= len(buf):
            return index
        binary_type = buf[index]
        index += 1

        if binary_type == 16:
            index += 8
        elif binary_type == 14:
            # dims
            if index + 1 >= len(buf):
                return index
            index += 1
            if index >= len(buf):
                return index
            dims = buf[index]
            index += 1

            total_elements = 1
            for _ in range(dims):
                if index + 4 > len(buf):
                    return index
                dim_size = struct.unpack('<i', buf[index:index + 4])[0]
                index += 4
                total_elements *= dim_size

            elem_size = 8
            index += total_elements * elem_size
        else:
            pass

        return index

    def close(self):
        if self._client_sock:
            self._client_sock.close()
            self._client_sock = None
        if self._sock:
            self._sock.close()
            self._sock = None

    def __exit__(self, _ex_type, _ex_value, _ex_tb):
        self.close()


class UdpServer:
    """Collects the datagrams a ``udp::`` sender sends to it."""

    def __init__(self):
        self._sock = None
        self.datagrams = []

    def __enter__(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind(('127.0.0.1', 0))
        self.port = self._sock.getsockname()[1]
        return self

    def recv(self, wait_timeout_sec=1.0, quiet_sec=0.1):
        """Every datagram that arrives until none has for `quiet_sec`,
        waiting up to `wait_timeout_sec` for the first."""
        new_datagrams = []
        timeout = wait_timeout_sec
        while select.select([self._sock], [], [], timeout)[0]:
            new_datagrams.append(self._sock.recv(65536))
            timeout = quiet_sec
        self.datagrams.extend(new_datagrams)
        return new_datagrams

    def close(self):
        if self._sock:
            self._sock.close()
            self._sock = None

    def __exit__(self, _ex_type, _ex_value, _ex_tb):
        self.close()


SETTINGS_WITH_PROTOCOL_VERSION_V1 = '{"config":{"release.type":"OSS","release.version":"[DEVELOPMENT]","line.proto.support.versions":[1],"ilp.proto.transports":["tcp","http"],"posthog.enabled":false,"posthog.api.key":null,"cairo.max.file.name.length":127},"preferences.version":0,"preferences":{}}'
SETTINGS_WITH_PROTOCOL_VERSION_V2 = '{"config":{"release.type":"OSS","release.version":"[DEVELOPMENT]","line.proto.support.versions":[2],"ilp.proto.transports":["tcp","http"],"posthog.enabled":false,"posthog.api.key":null,"cairo.max.file.name.length":127},"preferences.version":0,"preferences":{}}'
SETTINGS_WITH_PROTOCOL_VERSION_V3 = '{"config":{"release.type":"OSS","release.version":"[DEVELOPMENT]","line.proto.support.versions":[3],"ilp.proto.transports":["tcp","http"],"posthog.enabled":false,"posthog.api.key":null,"cairo.max.file.name.length":127},"preferences.version":0,"preferences":{}}'
SETTINGS_WITH_PROTOCOL_VERSION_V4 = '{"config":{"release.type":"OSS","release.version":"[DEVELOPMENT]","line.proto.support.versions":[4],"ilp.proto.transports":["tcp","http"],"posthog.enabled":false,"posthog.api.key":null,"cairo.max.file.name.length":127},"preferences.version":0,"preferences":{}}'
SETTINGS_WITH_PROTOCOL_VERSION_V1_V2_V3 = '{"config":{"release.type":"OSS","release.version":"[DEVELOPMENT]","line.proto.support.versions":[1,2,3],"ilp.proto.transports":["tcp","http"],"posthog.enabled":false,"posthog.api.key":null,"cairo.max.file.name.length":127},"preferences.version":0,"preferences":{}}'
SETTINGS_WITHOUT_PROTOCOL_VERSION = '{ "release.type": "OSS", "release.version": "[DEVELOPMENT]", "acl.enabled": false, "posthog.enabled": false, "posthog.api.key": null }'

class _NoReverseDnsHTTPServer(hs.HTTPServer):
    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]

class HttpServer:
    def __init__(self, settings=SETTINGS_WITH_PROTOCOL_VERSION_V1_V2_V3, delay_seconds=0):
        self.delay_seconds = delay_seconds
        self.requests = []
        self.responses = []
        self.headers = []
        self.settings = settings
        self._ready_event = None
        self._stop_event = None
        self._http_server = None
        self._http_server_thread = None

    def _serve(self):
        self._http_server.serve_forever()
        self._stop_event.set()

    def create_handler(self):
        delay_seconds = self.delay_seconds
        requests = self.requests
        headers = self.headers
        responses = self.responses
        server_settings = self.settings.encode('utf-8')

        class IlpHttpHandler(hs.BaseHTTPRequestHandler):
            def do_GET(self):
                try:
                    time.sleep(delay_seconds)
                    headers.append({key: value for key, value in self.headers.items()})
                    if len(server_settings) == 0:
                        self.send_error(404, "Endpoint not found")
                    else:
                        if self.path == '/settings':
                            response_data = server_settings
                            self.send_response(200)
                            self.send_header('Content-Type', 'application/json')
                            self.send_header('Content-Length', len(response_data))
                            self.end_headers()
                            self.wfile.write(response_data)
                        else:
                            self.send_error(404, "Endpoint not found")
                    self.close_connection = False
                except BrokenPipeError:
                    pass

            def do_POST(self):
                time.sleep(delay_seconds)

                try:
                    headers.append({key: value for key, value in self.headers.items()})
                    content_length = int(self.headers['Content-Length'])
                    body = self.rfile.read(content_length)
                    requests.append(body)
                    try:
                        wait_ms, code, content_type, body = responses.pop(0)
                    except IndexError:
                        wait_ms, code, content_type, body = 0, 200, None, None
                    if isinstance(wait_ms, threading.Event):
                        # Allow timeout tests to hold the reply until the client
                        # has timed out. The bound keeps a broken client from
                        # hanging the suite indefinitely.
                        wait_ms.wait(timeout=10)
                    else:
                        time.sleep(wait_ms / 1000)
                    self.send_response(code)
                    if content_type:
                        self.send_header('Content-Type', content_type)
                    if body:
                        self.send_header('Content-Length', len(body))
                    elif code >= 200 and code not in (204, 304):
                        # This handler answers in HTTP/1.0 but keeps the
                        # connection open, so an empty body must be declared:
                        # a client that drains the body to reuse the
                        # connection -- as the sender does after a 401 or a
                        # retried 5xx -- otherwise reads until EOF, and the
                        # single-threaded server waits for its next request
                        # until the client's request timeout (10 s) ends both.
                        self.send_header('Content-Length', 0)
                    self.end_headers()
                    if body:
                        self.wfile.write(body)
                    self.close_connection = False
                except BrokenPipeError:
                    pass

        return IlpHttpHandler

    def __enter__(self):
        self._stop_event = threading.Event()
        handler_class = self.create_handler()
        self._http_server = _NoReverseDnsHTTPServer(('', 0), handler_class, bind_and_activate=True)
        self._http_server.timeout = 30
        # A daemon: tests raise KeyboardInterrupt at the next bytecode
        # boundary, which can be inside `__exit__` before `shutdown()`. The
        # interpreter must then fail at once, not wait at exit for a server
        # that was never asked to stop.
        self._http_server_thread = threading.Thread(
            target=self._serve, daemon=True)
        self._http_server_thread.start()
        return self

    def __exit__(self, _ex_type, _ex_value, _ex_tb):
        self._http_server.shutdown()
        self._http_server.server_close()
        self._stop_event.set()

    @property
    def port(self):
        return self._http_server.server_port
