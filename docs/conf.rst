.. _sender_conf:

=============
Configuration
=============

Configuration strings configure both the deployment-level QWP/WebSocket
:class:`QuestDB <questdb.QuestDB>` handle and the connection-level standalone
:class:`Sender <questdb.Sender>`:

.. code-block:: python

    import questdb

    conf = "ws::addr=localhost:9000;username=admin;password=quest;"
    with questdb.connect(conf) as db:
        ...

.. code-block:: python

    from questdb import Sender

    conf = "http::addr=localhost:9009;username=admin;password=quest;"
    with Sender.from_conf(conf) as sender:
        ...

The format of the configuration string is::

    <protocol>::<key>=<value>;<key>=<value>;...;

.. note::

    The keys are case-sensitive.
    Unrecognized keys are rejected by ``Sender.from_conf()`` and
    ``Sender.from_env()`` with ``QuestDBErrorCode.ConfigError``. Use only
    keys supported by the selected protocol.

The valid protocols are:

* ``ws``: QWP/WebSocket (QuestWire Protocol) — **recommended**
* ``wss``: QWP/WebSocket with TLS — **recommended**
* ``http``: ILP/HTTP
* ``https``: ILP/HTTP with TLS
* ``tcp``: ILP/TCP
* ``tcps``: ILP/TCP with TLS
* ``udp``: QWP/UDP

``ws`` / ``wss`` configure the :class:`QuestDB <questdb.QuestDB>` handle via
:func:`questdb.connect` and the standalone
:class:`Sender <questdb.Sender>` alike; the other protocols are
:class:`Sender <questdb.Sender>`-only. If you're unsure which protocol to
use, see :ref:`sender_which_protocol`.

Only the ``addr=host:port`` key is mandatory. It specifies the hostname and port
of the QuestDB server.

The same configuration string can also be loaded from the ``QDB_CLIENT_CONF``
environment variable. This is useful for keeping sensitive information out of
your code.

.. code-block:: bash

    export QDB_CLIENT_CONF="http::addr=localhost:9009;username=admin;password=quest;"

.. code-block:: python

    from questdb import Sender

    with Sender.from_env() as sender:
        ...

Connection
==========

* ``addr`` - ``str``: The address of the server in the form of
  ``host:port``.

  This key-value pair is mandatory, but the port can be defaulted.
  If omitted, the port will be defaulted to 9009 for TCP(s),
  9000 for HTTP(s) and QWP/WebSocket, and 9007 for QWP/UDP.

  For ``ws`` / ``wss`` the value may be a comma-separated server list naming
  every node of the deployment, e.g.
  ``ws::addr=node1:9000,node2:9000,node3:9000;``. One configuration string
  configures the whole deployment; the client walks the list to find a
  suitable node and fails over within it.

* ``bind_interface`` - TCP/QWP-UDP only, ``str``: Network interface to bind
  from. Useful if you have an accelerated network interface (e.g. Solarflare)
  and want to use it.

  The default is ``0.0.0.0``.

* ``max_datagram_size`` - QWP/UDP-only, ``int > 0``: Maximum UDP datagram
  payload size in bytes.

  Default: 1400.

* ``multicast_ttl`` - QWP/UDP-only, ``int (0-255)``: Multicast TTL
  (time-to-live) for UDP datagrams.

  Default: 1.

* ``qwp_ws_progress`` - QWP/WebSocket-only, ``background`` | ``manual``:
  Whether frame acknowledgements are progressed on a background thread
  (``background``) or only when the sender's drive/await/flush methods are
  called (``manual``).

  Default: ``background``.

.. _sender_conf_pooling:

Connection pooling (QWP/WebSocket)
==================================

The following keys apply to the :class:`QuestDB <questdb.QuestDB>` handle
returned by :func:`questdb.connect` (or
:meth:`QuestDB.from_conf <questdb.QuestDB.from_conf>`), which owns
connection pools for both ingestion and queries. The key names align with
the Java client's configuration.

* ``sender_pool_min`` - ``int``: Warm/minimum sender (ingestion)
  connections the reaper keeps once connections have been opened.

  Default: 1.

* ``sender_pool_max`` - ``int``: Cap on the ingestion and direct
  (DataFrame) pools, each capped independently.

  Default: 4.

* ``query_pool_min`` - ``int``: Warm/minimum reader (query) connections.

  Default: 1.

* ``query_pool_max`` - ``int``: Cap on the reader pool.

  Default: 4.

* ``query_timeout_ms`` - ``int``: How long the server lets each statement
  sent through :meth:`QuestDB.query <questdb.QuestDB.query>`,
  :meth:`QuestDB.execute <questdb.QuestDB.execute>` or a reader lease run,
  in place of its own ``query.timeout``. The server applies no ceiling, so a
  value above ``query.timeout`` lets a long statement finish. A statement
  that runs past it raises :class:`QuestDBError <questdb.QuestDBError>` with
  ``code`` set to ``QuestDBErrorCode.QueryTimeout``. ``0`` leaves the
  server's own timeout in place.

  It needs a server that supports per-query timeouts. Against one that does
  not, which includes QuestDB 10.0.1, every statement is refused with
  ``QuestDBErrorCode.UnsupportedServer`` before it is sent.

  Default: 0.

* ``acquire_timeout_ms`` - ``int``: How long a borrow at the cap waits for
  a connection to be returned before failing. ``0`` fails fast.

  Default: 5000.

* ``idle_timeout_ms`` - ``int``: Idle time after which above-minimum idle
  connections are reaped.

  Default: 60000.

* ``pool_reap`` - ``'auto'`` | ``'manual'``: With ``auto``, a background
  thread periodically reaps idle above-minimum connections per
  ``idle_timeout_ms``. With ``manual``, no background thread runs and the
  application calls :meth:`QuestDB.reap_idle <questdb.QuestDB.reap_idle>`
  on its own cadence.

  Default: ``'auto'``.

* ``sf_dir`` - ``str``: Opt-in directory for disk-backed store-and-forward
  queues used by the pooled ingestion senders. DataFrame ingestion
  (:meth:`QuestDB.dataframe <questdb.QuestDB.dataframe>` and the
  ``dataframe()`` method on pooled and standalone ws senders) always uses
  the direct column path and is independent of ``sf_dir``. See
  :ref:`sender_conf_sf` for the queue's own settings.

.. _sender_conf_reconnect:

Reconnect and delivery (QWP/WebSocket)
======================================

Row senders publish frames into a local store-and-forward queue; a
background runner delivers them and reconnects on transient failures,
walking the ``addr`` server list.

* ``reconnect_max_duration_millis`` - ``int``: Total reconnect/failover
  budget after a connection loss. Protocol-version failures are terminal and
  are not retried. A server that rejects the credential (HTTP 401 or 403), or
  refuses the :ref:`owned_by <sender_conf_owned_by>` owner (HTTP 403), stops
  a sender only before its first connection; once connected, the sender
  keeps reconnecting with capped backoff and reports each rejected attempt
  (see :ref:`token_rejections`).

  Default: 300000 (5 minutes).

* ``reconnect_initial_backoff_millis`` - ``int``: First reconnect delay;
  subsequent attempts back off exponentially with jitter.

  Default: 100.

* ``reconnect_max_backoff_millis`` - ``int``: Reconnect delay ceiling.

  Default: 5000.

* ``connect_timeout`` - ``int``: Per-attempt TCP/TLS/upgrade connect
  deadline in milliseconds. Unset, the operating system's TCP deadline
  applies (background drainers use a finite internal fallback).

* ``close_flush_timeout_millis`` - ``int``: Best-effort drain window when a
  connection is retired or the handle closes. An in-memory queue that
  cannot drain within it loses its remaining tail; a disk-backed queue
  (``sf_dir``) keeps it for restart replay.

  Default: 5000.

* ``request_durable_ack`` - ``'off'`` | ``'local'`` | ``'replicated'`` |
  ``'on'`` | ``'local,replicated'``: Negotiate durable acknowledgements,
  which the server sends once frames are durably stored:

  * ``'local'``: the server has flushed the frames to its own disk, which
    survives a server power loss but not the loss of that disk or a failover
    to another node. Needs a server running ``cairo.commit.mode=adaptive``,
    which QuestDB 10.1.0, QuestDB Enterprise 4.1.0 and earlier releases do
    not have.
  * ``'replicated'``, or its original name ``'on'``: the frames reached
    replication storage (e.g. object storage), so they survive the loss of
    the server. QuestDB Enterprise only; Enterprise 4.1.0 and earlier
    accept only ``'on'``.
  * ``'local,replicated'``: both. Needs QuestDB Enterprise running
    ``cairo.commit.mode=adaptive``, which a replicating primary does only
    when the mode is set explicitly.

  The connection fails unless the server grants every level requested.
  The store-and-forward queue keeps each frame for replay until its durable
  acknowledgement arrives (with ``'local,replicated'``, the replicated one).
  This client's acknowledgement waits --
  :meth:`PooledSender.wait <questdb.PooledSender.wait>`, ``flush(wait=True)``
  and ``await_acked_fsn()`` -- wait for the ordinary OK acknowledgement,
  whatever this is set to.

  Default: ``'off'``.

* ``durable_ack_keepalive_interval_millis`` - ``int``: Keepalive ping
  cadence while waiting for durable acknowledgements.

  Default: 200.

* ``error_inbox_capacity`` - ``int >= 16``: Per-connection capacity of the
  server-rejection diagnostic ring (oldest entries are dropped on
  overflow, counted by
  :func:`Sender.error_events_dropped <questdb.Sender.error_events_dropped>`).

  Default: 256.

.. _sender_conf_sf:

Store-and-forward queue (QWP/WebSocket)
=======================================

* ``sender_id`` - ``str``: Base identity for disk store-and-forward slots
  (``<sf_dir>/<sender_id>-ingest-<index>``). Give each handle sharing an
  ``sf_dir`` a distinct ``sender_id`` so restart replay reopens the right
  slots.

  Default: ``'default'``.

* ``sf_max_segment_bytes`` - ``int``: Segment and single-payload size cap for the
  store-and-forward queue.

  Default: 4194304 (4 MiB).

* ``sf_max_total_bytes`` - ``int``: Total queue budget per sender
  connection. When producers outrun the server past this budget,
  publication waits up to ``sf_append_deadline_millis`` for ack-driven
  space, then raises.

  Default: 134217728 (128 MiB) in memory; 10737418240 (10 GiB) with
  ``sf_dir``.

* ``sf_append_deadline_millis`` - ``int``: Maximum no-progress wait for
  queue space before publication fails.

  Default: 30000.

* ``drain_orphans`` - ``'on'`` | ``'off'``: Also adopt and replay unowned
  disk slots left in ``sf_dir`` by senders with *other* ``sender_id``
  bases. The pool always recovers its own managed slots on restart. Either
  way the rows are replayed under this handle's :ref:`owned_by
  <sender_conf_owned_by>`, not that of the sender that queued them.

  Default: ``'off'``.

* ``max_background_drainers`` - ``int``: Concurrency cap for background
  slot recovery drains.

  Default: 4.

.. _sender_conf_egress:

Query egress (QWP/WebSocket)
============================

These keys shape :meth:`QuestDB.query <questdb.QuestDB.query>` /
:meth:`QuestDB.reader <questdb.QuestDB.reader>` connections.

* ``query_timeout_ms`` - ``int``: Default per-query timeout in milliseconds
  for queries run through :class:`QuestDB <questdb.QuestDB>` and
  :class:`PooledReader <questdb.PooledReader>`, replacing the server-wide
  ``query.timeout``. ``timeout=`` on ``query()`` / ``execute()`` overrides it
  per query, and ``timeout=0`` clears it. Requires a server advertising
  ``CAP_QUERY_TIMEOUT``: against an older one every query is refused before
  it is sent, with ``QuestDBErrorCode.UnsupportedServer``, while a non-zero
  value is in effect; the connection is untouched by the refusal.

  Default: 0 (no client-supplied timeout).

* ``compression`` - ``'raw'`` | ``'zstd'`` | ``'auto'``: Result-set
  compression. ``auto`` accepts Zstandard when the server supports it;
  decompression is transparent.

  Default: ``'raw'``.

* ``compression_level`` - ``int (1-22)``: Zstandard level advertised to the
  server (which clamps to its supported range). Ignored with
  ``compression=raw``.

  Default: 1.

* ``target`` - ``'any'`` | ``'primary'`` | ``'replica'``: Cluster role the
  reader connections must land on.

  Default: ``'any'``.

* ``failover`` - ``'on'`` | ``'off'``: Permit mid-query failover to another
  endpoint of the ``addr`` list.

  Default: ``'on'``.

* ``failover_max_attempts`` - ``int``: Total execute attempts per query,
  including the first.

  Default: 8.

* ``failover_max_duration_ms`` - ``int``: Overall failover budget per
  query; ``0`` means unbounded.

  Default: 30000.

* ``failover_backoff_initial_ms`` - ``int``: First retry delay; ``0``
  disables sleeping between attempts.

  Default: 50.

* ``failover_backoff_max_ms`` - ``int``: Retry-delay ceiling.

  Default: 1000.

Advanced QWP tuning
===================

Rarely needed; the defaults suit most deployments.

* ``max_frame_rejections`` - ``int``: Consecutive no-progress rejections of
  the same frame before the client stops retrying it and turns terminal.
  Default: 4.

* ``poison_min_escalation_window_millis`` - ``int``: Minimum wall-clock
  window over which those rejections must spread before escalation.
  Default: 5000.

.. _sender_conf_auth:

Authentication
==============

If you're using QuestDB enterprise you can read up on creating and permissioning
users in the `Enterprise quickstart <https://questdb.com/docs/guides/enterprise-quick-start/#4-ingest-data-influxdb-line-protocol>`_
and the `role-based access control <https://questdb.com/docs/operations/rbac/>`_ guides.

HTTP Bearer Token
-----------------
* ``token`` - ``str``: Bearer token for HTTP authentication.

HTTP Basic Auth
---------------

* ``username`` - ``str``: Username for HTTP basic authentication.
* ``password`` - ``str``: Password for HTTP basic authentication.

TCP Auth
--------

* ``username`` - ``str``: Username for TCP authentication (A.K.A. *kid*).
* ``token`` - ``str``: Token for TCP authentication (A.K.A. *d*).
* ``token_x`` - ``str``: Token X for TCP authentication (A.K.A. *x*).
* ``token_y`` - ``str``: Token Y for TCP authentication (A.K.A. *y*).

You can additionally set the ``auth_timeout`` parameter (milliseconds) to
control how long the client will wait for a response from the server during
the authentication process. The default is 15 seconds.

See the :ref:`auth_and_tls_example` example for more details.

Token providers (rotating Bearer tokens)
----------------------------------------

Token providers are the credentials with **no configuration-string key**. A
rotating token provider is a live object, so it is passed as a Python keyword
argument instead — ``oidc_auth=`` for OIDC device-flow sign-in, or
``bearer_token_provider=`` for any other rotating Bearer token — to
:func:`questdb.connect`, :class:`questdb.Sender`,
:meth:`questdb.Sender.from_conf`, :meth:`questdb.Sender.from_env` or
:meth:`questdb.QuestDB.from_conf`. The configuration-string keys
``token_provider``, ``azure_resource``, ``azure_client_id`` and
``azure_credential`` are rejected.

The two are mutually exclusive with each other and with the fixed credentials
above: passing one alongside ``token``, ``username`` or ``password`` raises
:class:`~questdb.QuestDBError` with ``code`` set to
``QuestDBErrorCode.ConfigError``. Supported on HTTP(S) and QWP/WebSocket; TCP
and UDP are rejected. Use ``https::`` or ``wss::``: over plain ``http::`` or
``ws::`` to a non-loopback host the token is sent in cleartext on every flush
or (re)connect.

For ``oidc_auth``, resolving a fresh token is bounded by the provider's own
``timeout``, not by ``request_timeout`` or ``retry_timeout``: see
:ref:`auth-token-wait`.

See the :ref:`oidc_auth` guide and :ref:`refreshing_token_provider`.

.. _sender_conf_owned_by:

Owner of auto-created tables (QWP/WebSocket)
--------------------------------------------

QWP/WebSocket ingestion creates the tables and columns a sender writes that do
not exist yet, and QuestDB Enterprise grants the owner permissions on them to
the principal that created them.

* ``owned_by`` - QWP/WebSocket-only, ``str``: The user, group or service
  account to receive those permissions instead, the way ``OWNED BY`` does in
  SQL, for every table the sender creates and every column it adds. The
  principal may name itself or one of its groups, and the built-in admin any
  existing user, group or service account except an external user. An
  external user, one that authenticates with an OIDC token (``oidc_auth=``,
  or ``bearer_token_provider=`` with an Entra ID token, for example), cannot
  hold permissions itself, so it must name one of its groups to have tables
  and columns auto-created at all. Writing to existing tables and columns
  needs no owner. Requires QuestDB Enterprise with access control.

  Default: unset.

.. code-block:: python

    import questdb

    with questdb.connect(
            'wss::addr=db.example.com:9000;owned_by=fxIngest;',
            bearer_token_provider=provider) as db:
        ...

It can also be passed as a keyword argument:
``questdb.connect(..., owned_by='fxIngest')``,
``Sender(Protocol.Wss, host, port, owned_by='fxIngest')``,
``Sender.from_conf(conf, owned_by='fxIngest')`` or
``Sender.from_env(owned_by='fxIngest')``.

The owner is sent on the WebSocket upgrade of every connection, reconnects
and failovers included, and the server checks it there:

* An owner the principal may not name is refused with HTTP 403 and the
  server's reason, such as ``owned_by refused: fxIngest does not exist``.
  QuestDB open source, and QuestDB Enterprise with access control disabled,
  cannot set an owner, so a version that supports ``owned_by`` refuses every
  owner the same way; an earlier one predates it (see the next point). A
  connection that is waited for -- a sender's first connection, an eager
  :func:`questdb.connect` -- fails with
  :class:`QuestDBError <questdb.QuestDBError>`, ``code`` set to
  ``QuestDBErrorCode.AuthError``, and the reason in the message. A sender
  that has already connected handles a refused reconnect like a rejected
  credential instead: it keeps reconnecting with capped backoff, keeps its
  unacknowledged rows, and reports each refused attempt as a
  :attr:`ConnectionEventKind.AuthFailed
  <questdb.ConnectionEventKind.AuthFailed>` event, with the reason in its
  ``cause_msg``. See :ref:`token_rejections` for what a wait or a
  ``close()`` reports meanwhile.
* A server that predates ``owned_by``, such as QuestDB open source 10.2.0,
  ignores it, so the client rejects that server's upgrade rather than let it
  create tables that the owner does not own. With a single ``addr`` endpoint,
  or when every endpoint in the list is such a server, the connection fails
  with ``QuestDBErrorCode.ProtocolVersionError``; unlike a refusal, this is
  terminal on a reconnect too.

  When only some endpoints in the list lack ``owned_by``, as during a rolling
  upgrade, the client moves on to the others instead, and a reconnect carries
  on with one that confirms the owner. A connect that finds no usable
  endpoint then fails with the error of the others, such as
  ``QuestDBErrorCode.RoleMismatch`` from a replica or
  ``QuestDBErrorCode.SocketError`` from an unreachable node, and its message
  need not mention ``owned_by``. A ``connection_listener`` is told which
  endpoint did not confirm the owner: it receives a
  :attr:`ConnectionEventKind.EndpointAttemptFailed
  <questdb.ConnectionEventKind.EndpointAttemptFailed>` event for it, whose
  :attr:`cause_code <questdb.ConnectionEvent.cause_code>` is
  ``QuestDBErrorCode.ProtocolVersionError``.

The server checks the owner again before it creates each table or column: if
the principal may no longer name it, the write is rejected with a security
error and nothing is created. ``http``, ``https``, ``tcp``, ``tcps`` and
``udp`` reject ``owned_by``; the query side of :func:`questdb.connect`
accepts it and ignores it.

The owner belongs to the connection, not to the rows it carries. A
store-and-forward backlog (``sf_dir``) is replayed under the ``owned_by`` of
the sender that replays it, not of the one that queued it: a sender
restarted with another owner, or with none, replays its backlog under that
setting, and with ``drain_orphans=on`` the slots a sender adopts are
replayed under the adopting sender's. Use separate ``sf_dir`` directories
for backlogs that must keep different owners.

.. _sender_conf_tls:

TLS
===

TLS is enabled by selecting the ``tcps``, ``https``, or ``wss`` protocol.

See the `QuestDB enterprise TLS documentation <https://questdb.com/docs/operations/tls/>`_
on how to enable this feature in the server.

Open source QuestDB does not offer TLS support out of the box, but you can
still use TLS by setting up a proxy in front of QuestDB, such as
`HAProxy <https://www.haproxy.org/>`_.

TLS 1.3 connections offer the X25519MLKEM768 hybrid post-quantum key
exchange first. The server picks the group: with a server that does not
support the hybrid, or that prefers a classical group, they negotiate a
classical key exchange group instead.

* ``tls_ca`` - The remote server's certificate authority verification mechanism.

  * ``'webpki_roots'``: Use the
    `webpki-roots <https://crates.io/crates/webpki-roots>`_ Rust crate to
    recognize certificates.

  * ``'os_roots'``: Use the OS-provided certificate store.

  * ``'webpki_and_os_roots'``: Use both the
    `webpki-roots <https://crates.io/crates/webpki-roots>`_ Rust crate and
    the OS-provided certificate store to recognize certificates.

  * ``pem_file``: Path to a PEM-encoded certificate authority file.
    This is useful for testing with self-signed certificates.

  The default is: ``'webpki_and_os_roots'``.

* ``tls_roots`` - ``str``: Path to a PEM-encoded certificate authority file.
  When used it defaults the ``tls_ca`` to ``'pem_file'``.

  For ``wss``, this can also point at a JKS or PKCS#12 keystore when
  paired with ``tls_roots_password``.

* ``tls_roots_password`` - ``str``: Password for the JKS or PKCS#12 keystore
  configured by ``tls_roots``. This is supported only for ``wss``.

* ``tls_verify`` - ``'on'`` | ``'unsafe_off'``: Whether to verify the server's
  certificate. This should only be used for testing as a last resort and never
  used in production as it makes the connection vulnerable to man-in-the-middle
  attacks.
  
  The default is: ``'on'``.

As an example, if you are in a corporate environment and need to use the OS
certificate store, you can use the following configuration string::

    https::addr=localhost:9009;tls_ca=os_roots;

Alternatively, if you are testing with a self-signed certificate, you can use
the following configuration string::

    https::addr=localhost:9009;tls_roots=/path/to/cert.pem;

For more details on using self-signed test certificates, see:

* For Open Source QuestDB: https://github.com/questdb/c-questdb-client/blob/main/tls_certs/README.md#self-signed-certificates

* For QuestDB Enterprise: https://questdb.com/docs/operations/tls/#demo-certificates

.. _sender_conf_auto_flush:

Auto-flushing
=============

The following parameters control the :ref:`sender_auto_flush` behavior. Both
the standalone :class:`Sender <questdb.Sender>` and pooled QWP senders
auto-flush by default, with the API-specific thresholds below. Set
``auto_flush=off`` to disable the mode.

* ``auto_flush`` - ``'on'`` | ``'off'``: Global switch for the auto-flushing
  behavior. Default: ``'on'``.

* ``auto_flush_rows`` - ``int > 0`` | ``'off'``: The number of rows that will
  trigger a flush. Set to ``'off'`` to disable.

  *Default when auto-flush is enabled: 75000 (standalone HTTP) | 600
  (standalone TCP, QWP/UDP, QWP/WebSocket) | 1000 (pooled QWP/WebSocket).*

* ``auto_flush_bytes`` - ``int > 0`` | ``'off'``: The number of bytes that will
  trigger a flush. Set to ``'off'`` to disable.

  *Default when auto-flush is enabled: off (TCP, HTTP) | max_datagram_size
  (QWP/UDP, 1400 by default) | 90% of the effective frame cap (QWP/WebSocket,
  standalone and pooled; until the server advertises its cap, 90% of the lower
  of QuestDB's default cap, 2 MiB less 14 bytes, and the local queue cap).
  Explicit QWP/WebSocket thresholds above 90% of
  the effective cap are clamped. The QWP/WebSocket byte count is a local
  encoded-size estimate. Over QWP/WebSocket, ``off`` disables only this
  threshold: a buffer whose estimate reaches the full frame cap is still
  published.*

* ``auto_flush_interval`` - ``int > 0`` | ``'off'``: The time in milliseconds
  that will trigger a flush. Set to ``'off'`` to disable.
    
  *Default when auto-flush is enabled: 1000 milliseconds (standalone sender) |
  100 milliseconds (pooled QWP/WebSocket).*

.. _sender_conf_auto_flush_interval:

``auto_flush_interval``
-----------------------

The `auto_flush_interval` parameter controls how long the sender's buffer can be
left unflushed for after appending a new row via
:func:`Sender.row <questdb.Sender.row>`,
:func:`PooledSender.row <questdb.PooledSender.row>`, or the standalone
:func:`Sender.dataframe <questdb.Sender.dataframe>` method.
It is defined in milliseconds.

This parameter does *not* create a background timer. The client checks the
elapsed time only when another row is appended. A standalone sender measures
from its last flush. A pooled sender starts measuring when the first row enters
an empty buffer, so holding an unused lease does not consume its interval. If
the elapsed time meets the configured ``auto_flush_interval``, appending the
next row publishes the current buffer.

Consider the following example:

.. code-block:: python

    from questdb import Sender, TimestampNanos
    import time
    conf = "http::addr=localhost:9000;auto_flush_interval=1000;"
    with Sender.from_conf(conf) as sender:
        # row 1
        sender.row('table1', columns={'val': 1}, at=TimestampNanos.now())
        time.sleep(60)  # sleep for 1 minute
        # row 2
        sender.row('table2', columns={'val': 2}, at=TimestampNanos.now())

In this example above, "row 1" will not be flushed for a whole minute, until
"row 2" is added and the ``auto_flush_interval`` limit of 1 second is exceeded,
causing both "row 1" and "row 2" to be flushed together.

If you need consistent flushing at specific intervals, you should set
``auto_flush_interval=off`` and implement your own timer-based logic.
The :ref:`sender_advanced` documentation should help you.

.. _sender_conf_protocol_version:

Protocol Version
================

Specifies the version of InfluxDB Line Protocol to use.
Not applicable for QWP/UDP senders.

Here is a configuration string with ``protocol_version=2`` for ``TCP``::

    tcp::addr=localhost:9000;protocol_version=2;

Valid options are:

* ``1`` - Text-based format compatible with InfluxDB database when used over HTTP.

* ``2`` - Array support and binary format serialization for 64-bit floats (version specific to QuestDB).

* ``3`` - Decimal type support (requires QuestDB 9.2.0+). Also includes all features from version 2.

* ``auto`` (default) - Automatic version selection based on protocol type.

  HTTP/HTTPS: Auto-detects server capability during handshake (supports version negotiation)

  TCP/TCPS: Defaults to version 1 for compatibility

.. note::
    Protocol version ``2`` requires QuestDB server version 9.0.0 or higher.
    
    Protocol version ``3`` requires QuestDB server version 9.2.0 or higher and
    is needed for ingesting data into ``DECIMAL`` columns.

.. _sender_conf_buffer:

Buffer
======

Settings for the sender's internal serialization buffer.

* ``protocol_version`` - ``int (1, 2, 3)``: Buffer protocol version.
  Version 3 is required for ``DECIMAL`` columns.

* ``init_buf_size`` - ``int > 0``: Initial buffer capacity.
    
  Default: 65536 (64KiB).

* ``max_buf_size`` - ``int > 0``: Maximum flushable buffer capacity.
    
  Default: 104857600 (100MiB).

* ``max_name_len`` - ``int > 0``: Maximum length of a table or column name.

  Default: 127.

.. _sender_conf_request:

HTTP Request
============

The following parameters control the HTTP request behavior.

* ``retry_timeout`` - ``int > 0``: The time in milliseconds to continue retrying
  after a failed HTTP request. The interval between retries is an exponential
  backoff starting at 10ms and doubling after each failed attempt up to
  ``retry_max_backoff_millis``.
    
  Default: 10000 (10 seconds).

* ``retry_max_backoff_millis`` - ``int >= 10``: Maximum per-attempt backoff in
  milliseconds for the HTTP retry loop. As a ``Sender`` / ``from_conf`` /
  ``from_env`` keyword argument this is named ``retry_max_backoff``.

  Default: 1000 (1 second).

* ``request_timeout`` - ``int > 0``: The time in milliseconds to wait for a
  response from the server. This is in addition to the calculation derived from
  the ``request_min_throughput`` parameter.
    
  Default: 10000 (10 seconds).

* ``request_min_throughput`` - ``int > 0``: Minimum expected throughput in
  bytes per second for HTTP requests. If the throughput is lower than this
  value, the connection will time out.
  This is used to calculate an additional timeout on top of ``request_timeout``.
  This is useful for large requests.
  You can set this value to ``0`` to disable this logic.
    
  Default: 102400 (100 KiB/s).


The final request timeout calculation is::

    request_timeout + (buffer_size / request_min_throughput)
