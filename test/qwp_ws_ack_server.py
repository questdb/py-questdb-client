import base64
import hashlib
import pathlib
import select
import socket
import ssl
import struct
import threading
import time


WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
CERTS_DIR = pathlib.Path(__file__).parent / 'certs'
TLS_CA = CERTS_DIR / 'ca.crt'
TLS_CERT = CERTS_DIR / 'server.crt'
TLS_KEY = CERTS_DIR / 'server.key'
QWP_STATUS_OK = 0x00
QWP_FLAG_DEFER_COMMIT = 0x01


class QwpRecordingProxy:
    """Transparent TCP proxy that records QWP WebSocket upgrade auth."""

    def __init__(self, target_host, target_port, *, host="127.0.0.1"):
        self.host = host
        self.target_host = target_host
        self.target_port = target_port
        self.port = None
        self._sock = None
        self._stop = threading.Event()
        self._thread = None
        self._handlers = []
        self._lock = threading.Lock()
        self.upgrade_authorizations = []
        self.upgrade_paths = []
        self.errors = []

    def __enter__(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, 0))
        self._sock.listen()
        self._sock.settimeout(0.2)
        self.port = self._sock.getsockname()[1]
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, _exc_type, _exc, _tb):
        self._stop.set()
        try:
            with socket.create_connection((self.host, self.port), timeout=0.2):
                pass
        except OSError:
            pass
        self._thread.join(timeout=2)
        for handler in list(self._handlers):
            handler.join(timeout=2)
        self._sock.close()

    def snapshot(self):
        with self._lock:
            return {
                "upgrade_authorizations": list(
                    self.upgrade_authorizations),
                "upgrade_paths": list(self.upgrade_paths),
                "errors": list(self.errors),
            }

    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                client, _addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self._stop.is_set():
                client.close()
                break
            handler = threading.Thread(
                target=self._proxy_connection,
                args=(client,),
                daemon=True)
            self._handlers.append(handler)
            handler.start()

    def _proxy_connection(self, client):
        upstream = None
        try:
            upstream = socket.create_connection(
                (self.target_host, self.target_port), timeout=5)
            request = _read_until(client, b"\r\n\r\n")
            with self._lock:
                self.upgrade_authorizations.append(
                    _optional_header(request, "Authorization"))
                self.upgrade_paths.append(_request_path(request))
            upstream.sendall(request)
            self._relay(client, upstream)
        except (BrokenPipeError, ConnectionResetError,
                ConnectionAbortedError, ConnectionError):
            pass
        except Exception as exc:
            with self._lock:
                self.errors.append(repr(exc))
        finally:
            for stream in (client, upstream):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass

    def _relay(self, client, upstream):
        peers = {client: upstream, upstream: client}
        while not self._stop.is_set():
            readable, _, _ = select.select(list(peers), [], [], 0.2)
            for source in readable:
                data = source.recv(65536)
                if not data:
                    return
                peers[source].sendall(data)


class QwpAckServer:
    def __init__(self, *, host="127.0.0.1", ack_delay_s=0.0,
                 close_plan=None, max_batch_size=0,
                 defer_aware_acks=False, record_payloads=False,
                 error_status=None, error_message=b"mock rejection",
                 tls=False, required_authorization=None,
                 close_after_upgrade_unless_authorization=None,
                 durable_ack=False, idle_timeout_s=30, upgrade_gate=None,
                 ack_gate=None, owned_by_echo=True, owned_by_refusal=None):
        """
        `close_plan`: iterable consumed one value per accepted connection;
        a connection with value N is closed after handling its Nth binary
        frame (0 = right after the upgrade). None (or an exhausted plan)
        means the connection is served normally.

        `max_batch_size`: when > 0, advertised as `X-QWP-Max-Batch-Size`
        in the upgrade response, capping the client's per-frame size.

        `defer_aware_acks`: when True, mimic the real server's commit
        semantics — frames flagged QWP_FLAG_DEFER_COMMIT are not acked
        until the next non-deferred (commit-boundary) frame arrives,
        which acks cumulatively. Default acks every frame immediately.

        `record_payloads`: when True, retain each binary frame's full
        payload bytes (exposed as `binary_payloads` in `snapshot()`).

        `error_status`: when set (a QWP status byte, e.g. 0x03 for
        schema-mismatch), every binary frame is answered with an error
        response carrying that status instead of an OK ack.

        `tls`: when True, wrap every accepted connection in TLS using the
        self-signed certificate under ``test/certs`` (SAN: 127.0.0.1,
        localhost). Handshake failures are counted in
        ``tls_handshake_failures``, not ``errors``.

        `required_authorization`: when set, record every WebSocket upgrade's
        Authorization header and reject a mismatch with HTTP 401. This lets
        authentication integration tests verify initial and reconnected
        transport handshakes without implementing a complete QuestDB server.

        `close_after_upgrade_unless_authorization`: when set, complete the
        WebSocket upgrade for every credential but immediately close sessions
        whose Authorization value does not match. This deterministically keeps
        a reconnect loop active until a rotating provider supplies the expected
        credential, without a test-side sleep or a server-auth rejection.

        `idle_timeout_s`: seconds an upgraded connection may remain idle;
        None waits indefinitely. The HTTP upgrade always retains its own
        bounded timeout.

        `upgrade_gate`: when set to a `threading.Event`, every connection
        waits for it (at most 30 s) before answering the upgrade, so the
        client has not learned the advertised cap until the test sets it.

        `ack_gate`: when set to a `threading.Event`, every binary frame is
        counted and then waits for it (at most 30 s) before it is answered,
        so the client's frames stay unacknowledged until the test sets it.

        `owned_by_echo`: how the upgrade answers a request that names an
        owner in `X-QWP-Owned-By` (every request's value is recorded as
        `upgrade_owned_by`): True echoes it, as a server that accepts the
        owner does; False leaves the echo out, as a server that predates
        `owned_by` does; a str is echoed instead.

        `owned_by_refusal`: when set, refuse every upgrade that names an
        owner with HTTP 403 and this plain-text reason, as a server does
        with an owner the principal may not name.
        """
        self.host = host
        self.ack_delay_s = ack_delay_s
        self._close_iter = iter(close_plan) if close_plan is not None else None
        self.max_batch_size = max_batch_size
        self.durable_ack = durable_ack
        self.defer_aware_acks = defer_aware_acks
        self.record_payloads = record_payloads
        self.error_status = error_status
        self.error_message = error_message
        self.required_authorization = required_authorization
        self.close_after_upgrade_unless_authorization = (
            close_after_upgrade_unless_authorization)
        self.idle_timeout_s = idle_timeout_s
        self.upgrade_gate = upgrade_gate
        self.ack_gate = ack_gate
        self.owned_by_echo = owned_by_echo
        self.owned_by_refusal = owned_by_refusal
        self._tls_context = None
        if tls:
            self._tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            self._tls_context.load_cert_chain(str(TLS_CERT), str(TLS_KEY))
        self.tls_handshake_failures = 0
        self.port = None
        self._sock = None
        self._stop = threading.Event()
        self._thread = None
        self._handlers = []
        self._lock = threading.Lock()
        self.accept_count = 0
        self.finished_count = 0
        self.binary_frame_count = 0
        self.qwp1_frame_count = 0
        self.binary_bytes = 0
        self.binary_prefixes = []
        self.binary_payloads = []
        self.control_frame_count = 0
        self.upgrade_authorizations = []
        self.upgrade_paths = []
        self.upgrade_owned_by = []
        self.errors = []

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.stop()

    def start(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, 0))
        self._sock.listen()
        self._sock.settimeout(0.2)
        self.port = self._sock.getsockname()[1]
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self.port is not None:
            try:
                with socket.create_connection((self.host, self.port), timeout=0.2):
                    pass
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=2)
        for handler in list(self._handlers):
            handler.join(timeout=2)
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass

    def snapshot(self):
        with self._lock:
            return {
                "accepted_connections": self.accept_count,
                "finished_connections": self.finished_count,
                "binary_frames": self.binary_frame_count,
                "qwp1_frames": self.qwp1_frame_count,
                "binary_bytes": self.binary_bytes,
                "binary_prefixes": list(self.binary_prefixes),
                "binary_payloads": list(self.binary_payloads),
                "control_frames": self.control_frame_count,
                "upgrade_authorizations": list(
                    self.upgrade_authorizations),
                "upgrade_paths": list(self.upgrade_paths),
                "upgrade_owned_by": list(self.upgrade_owned_by),
                "errors": list(self.errors),
                "tls_handshake_failures": self.tls_handshake_failures,
            }

    def snapshot_when_closed(self, timeout_s=5.0):
        """Return :meth:`snapshot` once every accepted connection has
        finished. Call it after the client has closed.

        A handler counts each frame as it reads it, on its own thread,
        so a frame the client sent without waiting for an ack -- a
        deferred frame under ``defer_aware_acks`` -- can still be unread
        when the client call returns. A closed client's connections each
        reach EOF once their frames are read, so the counts are final
        when every handler has exited. Unlike
        :meth:`wait_binary_frames_settled`, this has no quiet-period
        fallback, which a slow runner's handler thread can outlast.
        """
        deadline = time.monotonic() + timeout_s
        while True:
            with self._lock:
                finished = self.finished_count == self.accept_count
            if finished or time.monotonic() >= deadline:
                return self.snapshot()
            time.sleep(0.001)

    def wait_binary_frames_settled(self, quiet_s=0.02, timeout_s=5.0):
        """Return the ``binary_frames`` count once no more are in flight.

        The count is incremented by each connection's handler thread as it
        reads frames off the wire, asynchronously to the client. On the
        happy path the client's commit waits for our ack (sent only after
        the frame is counted), so a snapshot is already settled. But a
        client that drops a *pipelined* connection — e.g. a mid-stream
        rejected dataframe that flushed a few deferred batches before
        raising — closes the socket without waiting; its handler keeps
        counting the already-sent frames after the client call returns.

        A dropped connection's socket is closed before the client call
        returns, so its handler reaches EOF and exits imminently. Once
        every accepted connection's handler has finished, no unread frame
        remains and the count is final — return it. If a connection is
        still open (an upfront reject leaves the pooled connection live,
        but then nothing was sent so the count cannot lag), fall back to
        returning once the count has held steady for ``quiet_s``.
        """
        deadline = time.monotonic() + timeout_s
        last = None
        stable_since = time.monotonic()
        while True:
            with self._lock:
                frames = self.binary_frame_count
                all_finished = self.finished_count == self.accept_count
            now = time.monotonic()
            if all_finished:
                return frames
            if frames != last:
                last = frames
                stable_since = now
            elif now - stable_since >= quiet_s:
                return frames
            if now >= deadline:
                return frames
            time.sleep(0.001)

    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                conn, _addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self._stop.is_set():
                conn.close()
                break
            with self._lock:
                self.accept_count += 1
            close_after = None
            if self._close_iter is not None:
                close_after = next(self._close_iter, None)
            handler = threading.Thread(
                target=self._handle_connection,
                args=(conn, close_after),
                daemon=True)
            self._handlers.append(handler)
            handler.start()

    def _handle_connection(self, conn, close_after):
        next_seq = 0
        frames_handled = 0
        if self._tls_context is not None:
            try:
                conn.settimeout(5)
                conn = self._tls_context.wrap_socket(conn, server_side=True)
            except (ssl.SSLError, OSError):
                with self._lock:
                    self.tls_handshake_failures += 1
                    self.finished_count += 1
                try:
                    conn.close()
                except OSError:
                    pass
                return
        try:
            if self.upgrade_gate is not None:
                self.upgrade_gate.wait(30)
            conn.settimeout(30)
            request = _read_until(conn, b"\r\n\r\n")
            authorization = _optional_header(request, "Authorization")
            owned_by = _optional_header(request, "X-QWP-Owned-By")
            with self._lock:
                self.upgrade_authorizations.append(authorization)
                self.upgrade_paths.append(_request_path(request))
                self.upgrade_owned_by.append(owned_by)
            if (self.required_authorization is not None
                    and authorization != self.required_authorization):
                conn.sendall(
                    b"HTTP/1.1 401 Unauthorized\r\n"
                    b"Content-Length: 0\r\n"
                    b"Connection: close\r\n\r\n")
                return
            if owned_by is not None and self.owned_by_refusal is not None:
                reason = self.owned_by_refusal.encode("utf-8")
                conn.sendall(
                    b"HTTP/1.1 403 Forbidden\r\n"
                    b"Content-Type: text/plain\r\n"
                    + f"Content-Length: {len(reason)}\r\n".encode("ascii")
                    + b"Connection: close\r\n\r\n"
                    + reason)
                return
            key = _header(request, "Sec-WebSocket-Key")
            accept = _compute_accept(key)
            response = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n"
                "X-QWP-Version: 1\r\n")
            if self.max_batch_size > 0:
                response += f"X-QWP-Max-Batch-Size: {self.max_batch_size}\r\n"
            if self.durable_ack:
                response += "X-QWP-Durable-Ack: enabled\r\n"
            if owned_by is not None and self.owned_by_echo is not False:
                echo = (owned_by if self.owned_by_echo is True
                        else self.owned_by_echo)
                response += f"X-QWP-Owned-By: {echo}\r\n"
            response += "\r\n"
            conn.sendall(response.encode("ascii"))
            if (
                    self.close_after_upgrade_unless_authorization is not None
                    and authorization !=
                    self.close_after_upgrade_unless_authorization):
                _fin_close(conn)
                return
            conn.settimeout(self.idle_timeout_s)
            if close_after is not None and close_after == 0:
                _fin_close(conn)
                return

            while not self._stop.is_set():
                frame = _read_frame(conn)
                if frame is None:
                    break
                _fin, opcode, payload = frame
                if opcode == 0x8:
                    with self._lock:
                        self.control_frame_count += 1
                    _write_frame(conn, 0x8, b"")
                    break
                if opcode == 0x9:
                    with self._lock:
                        self.control_frame_count += 1
                    _write_frame(conn, 0xA, payload)
                    continue
                if opcode != 0x2:
                    with self._lock:
                        self.control_frame_count += 1
                    continue

                with self._lock:
                    self.binary_frame_count += 1
                    if payload.startswith(b"QWP1"):
                        self.qwp1_frame_count += 1
                    self.binary_bytes += len(payload)
                    if len(self.binary_prefixes) < 16:
                        self.binary_prefixes.append(payload[:8].hex())
                    if self.record_payloads:
                        self.binary_payloads.append(payload)
                if self.ack_delay_s:
                    time.sleep(self.ack_delay_s)
                if self.ack_gate is not None:
                    self.ack_gate.wait(30)
                seq = next_seq
                next_seq += 1
                if self.error_status is not None:
                    _write_qwp_error(
                        conn, seq, self.error_status, self.error_message)
                elif not (self.defer_aware_acks
                          and _is_deferred_qwp_frame(payload)):
                    # Cumulative: one OK for `seq` also completes every
                    # deferred frame held back before it.
                    _write_qwp_ok(conn, seq)
                frames_handled += 1
                if close_after is not None and frames_handled >= close_after:
                    _fin_close(conn)
                    break
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            # The peer dropping its connection (e.g. a failed dataframe
            # call discarding uncommitted frames) is a normal lifecycle
            # event, not a protocol error.
            pass
        except Exception as exc:
            with self._lock:
                self.errors.append(repr(exc))
        finally:
            try:
                conn.close()
            except OSError:
                pass
            with self._lock:
                self.finished_count += 1


def _fin_close(conn):
    # A bare close() with unread client frames in the receive buffer takes
    # the RST path, and macOS loopback occasionally loses that RST: the
    # client's socket stays silently ESTABLISHED until its request timeout
    # (30s). A FIN is sequenced and retransmitted, so shutdown(SHUT_WR)
    # notifies the peer reliably; the short drain afterwards keeps the
    # receive queue empty so the final close() doesn't reset first.
    try:
        conn.shutdown(socket.SHUT_WR)
    except OSError:
        return
    conn.settimeout(0.2)
    try:
        while conn.recv(65536):
            pass
    except OSError:
        pass


def _read_exact(conn, length):
    chunks = []
    remaining = length
    while remaining:
        chunk = conn.recv(remaining)
        if not chunk:
            return None
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _read_until(conn, marker):
    data = bytearray()
    while marker not in data:
        chunk = conn.recv(256)
        if not chunk:
            raise ConnectionError("connection closed during HTTP upgrade")
        data.extend(chunk)
    return bytes(data)


def _header(request, name):
    text = request.decode("iso-8859-1")
    prefix = name.lower() + ":"
    for line in text.split("\r\n"):
        if line.lower().startswith(prefix):
            return line.split(":", 1)[1].strip()
    raise ValueError(f"missing HTTP header {name}")


def _optional_header(request, name):
    try:
        return _header(request, name)
    except ValueError:
        return None


def _request_path(request):
    request_line = request.decode("iso-8859-1").split("\r\n", 1)[0]
    parts = request_line.split()
    return parts[1] if len(parts) >= 2 else None


def _compute_accept(key):
    digest = hashlib.sha1((key + WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def _read_frame(conn):
    header = _read_exact(conn, 2)
    if header is None:
        return None
    fin = bool(header[0] & 0x80)
    opcode = header[0] & 0x0F
    masked = bool(header[1] & 0x80)
    short_len = header[1] & 0x7F
    if short_len == 126:
        ext = _read_exact(conn, 2)
        if ext is None:
            return None
        payload_len = struct.unpack("!H", ext)[0]
    elif short_len == 127:
        ext = _read_exact(conn, 8)
        if ext is None:
            return None
        payload_len = struct.unpack("!Q", ext)[0]
    else:
        payload_len = short_len

    mask = b""
    if masked:
        mask = _read_exact(conn, 4)
        if mask is None:
            return None
    payload = _read_exact(conn, payload_len)
    if payload is None:
        return None
    if masked:
        payload = bytes(byte ^ mask[index & 3]
                        for index, byte in enumerate(payload))
    return fin, opcode, payload


def _write_frame(conn, opcode, payload):
    frame = bytearray([0x80 | (opcode & 0x0F)])
    payload_len = len(payload)
    if payload_len <= 125:
        frame.append(payload_len)
    elif payload_len <= 0xFFFF:
        frame.append(126)
        frame.extend(struct.pack("!H", payload_len))
    else:
        frame.append(127)
        frame.extend(struct.pack("!Q", payload_len))
    frame.extend(payload)
    conn.sendall(frame)


def _is_deferred_qwp_frame(payload):
    return (len(payload) > 5
            and payload.startswith(b"QWP1")
            and payload[5] & QWP_FLAG_DEFER_COMMIT != 0)


def _write_qwp_ok(conn, wire_seq):
    payload = bytearray([QWP_STATUS_OK])
    payload.extend(struct.pack("<Q", wire_seq))
    payload.extend(struct.pack("<H", 0))
    _write_frame(conn, 0x2, payload)


def _write_qwp_error(conn, wire_seq, status, message):
    payload = bytearray([status])
    payload.extend(struct.pack("<Q", wire_seq))
    payload.extend(struct.pack("<H", len(message)))
    payload.extend(message)
    _write_frame(conn, 0x2, payload)
