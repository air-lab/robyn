# The `airley` branch

Robyn 0.88.0 with the changes [Airley](https://github.com/air-lab) runs its servers on. Every change is one
commit on top of the release commit `749e571b653361bbd0486e5c97bfadc7f6eb9cd0`; `main` follows
[sparckles/Robyn](https://github.com/sparckles/Robyn) unchanged. For anything but these changes, read the
upstream documentation.

## Working on the branch

- Airley pins a commit of this branch by its SHA, so the branch is never force-pushed. A new Robyn release is
  merged into it, not rebased under it.
- A change that alters the wheel raises the number in `version = "0.88.0+airley.<n>"` in `pyproject.toml`: one
  version always names one wheel.
- `cargo test --lib --locked` and upstream's `unit_tests` and `integration_tests` must pass. The behaviour below
  is also covered by tests in Airley, against a listener on a real socket.
- The wheel is bit-reproducible: Maturin's Rust SBOM is off, because it holds a random number and the build
  time. `SOURCE_DATE_EPOCH` fixes the times inside the archive.
- A change goes away when a Robyn release has an equivalent.

## actix

Robyn 0.88.0 locks actix-web 4.11.0 and actix-http 3.11.0, which have published advisories: request smuggling
(CVE-2026-73051 and later ones) and a header timeout that pipelined requests bypass. The branch uses actix-web
4.25.0, actix-http 3.24.0, actix-multipart 0.8.12 and actix-files 0.7.11.

- actix-web's default features stay off. They would serve HTTP/2 without TLS on every plain port, and pull in
  body compression and cookie 0.16; h2 0.3 and cookie 0.16 have advisories with no fixed release in their line.
  Set-Cookie headers are built by cookie 0.18.
- The `io-uring` cargo feature is gone, because actix removed the feature it switched on.
- A request without `Host`, with two `Host` or `Content-Type` fields, or with both `Content-Length` and
  `Transfer-Encoding` answers 400. So does a body the client cut short.

## pyo3

Robyn 0.88.0 uses pyo3 0.27.2, which has two published advisories: RUSTSEC-2026-0176, an out-of-bounds read in `nth`
of list and tuple iterators, and RUSTSEC-2026-0177, a missing `Sync` bound of `PyCFunction::new_closure`. Robyn's own
source calls neither. The branch uses pyo3 and pyo3-async-runtimes 0.30 and pythonize 0.30.

- The classes that Rust reads from Python by value say so (`from_py_object`); pyo3 no longer derives it.
- The module still declares that it needs the GIL (`gil_used = true`), as it did by default until pyo3 0.28. Its code
  was never checked for a Python without the GIL.

## Processes

Python runs on one processor per process, so a server uses a machine through several processes. `--workers` adds threads
that all wait for the same Python and gains nothing: 494 requests a second with one, 498 with two.

- **`--processes auto`** takes one for every processor the container may use (`cpu.max`), and never more than its memory
  (`memory.max`) holds if each grows to the size of the loaded application. Without either limit it takes eight at most.
  The log names the number and what decided it. `--fast` is as before: twice the cores of the host and one, whatever the
  limits.
- **A process that dies is replaced.** Robyn 0.88.0 went on with one less. The pause before the next one grows from 0.5 to
  30 s while starts fail; when every place has failed three times in a row, the server ends with code 1, so whoever runs
  it can see that.
- **The processes share the memory of the application.** The supervisor sets its objects aside (`gc.freeze`) before it
  copies itself, or the first full garbage collection would give each process a copy of its own.
- **Stopping.** SIGTERM and Ctrl+C reach the supervisor, which asks each process once. One that has not ended after
  `ROBYN_SHUTDOWN_TIMEOUT` seconds, 10 without the variable, is killed. The processes end with a supervisor that was
  killed.

## Queries

`QueryParams` writes nothing to the log. Robyn 0.88.0 logged the whole map again for every parameter at debug level, so one
GET with a 32 KB query kept the server busy for 5 s and wrote more than a gigabyte, with every secret in the query.

## Request bodies

**Size.** `ROBYN_MAX_PAYLOAD_SIZE` applies to every body, plain and multipart. A declared `Content-Length` over it
is refused before anything is read. A body over the limit answers 413, a broken one 400, as
`{"message", "code"}` with `PAYLOAD_TOO_LARGE` or `INVALID_REQUEST_BODY`. These refusals log at debug level.

**Memory.** All buffered bodies of a process share `ROBYN_MAX_BUFFERED_SIZE` bytes, counted as they arrive and
returned when the request has its answer; a streamed answer keeps its share until the stream ends or the client
leaves, because the generator may hold the request that long. Without the variable it is 128 MiB, or one largest
body when that is more; a smaller value than one largest body stops the start. A body that finds no room answers 503 `SERVER_BUSY`
with `Retry-After: 5`, and the log says so at most once a minute. The first 64 KiB of every body are free. The
count is of bytes on the wire: a process holds more while Python copies a body, so give it more memory than that.

**Pace.** A buffered body must bring 64 KiB more, or its end, within every `client_timeout` (30 s by default), or it
answers 408 `REQUEST_BODY_TIMEOUT`. `app.start(client_timeout=...)` also bounds the request head. `keep_alive_timeout`
stays unused: closing an idle connection that a proxy is about to reuse would answer some requests with 502.

**A client that does not read.** A client that takes nothing of its answer for `ROBYN_SEND_TIMEOUT` seconds, or
`app.start(send_timeout=...)`, is disconnected, and its generator is closed as for any client that left; 120 s by
default, 0 turns it off. It is the `TCP_USER_TIMEOUT` of the listening socket, so it also ends a connection whose
client vanished without a word while something was on its way to it. It works on Linux only. A slow client keeps its
connection, but its kernel says that there is room again only after a part of its buffer was read: in a test, 192 KiB
per timeout were enough with a default buffer and 96 KiB were not. With 120 s that is about 1.6 KiB/s.

**No body.** A request without `Content-Length` and `Transfer-Encoding` has no body, and nothing is read for it. actix makes a
body of all that follows a WebSocket handshake or a `CONNECT`, so on an ordinary route such a request was answered only at
the client timeout, with 408.

**Multipart.** A buffered body has at most 1,000 parts; one more answers 413 `PAYLOAD_TOO_LARGE`, because an empty
part costs the client 50 bytes and the server several allocations before any hook runs. `Request.multipart_parts` is an
ordered list with the field name, filename, declared content type and bytes of every part. `request.files` is keyed by
filename and loses repeated fields, order and type. Both show the same bytes object.

**A refused body.** The refusal carries `Connection: close`. The server writes the answer, then reads and drops the
rest of the body until its end, 5 s without data, or 30 s in all, and closes. Closing at once would reset the
connection and erase the answer before the client reads it (RFC 9112, section 9.6). A `Response` whose headers say
`Connection: close` closes the connection too.

**Hooks of a refusal.** A request with an unknown method (405) and one with a refused body (400, 408, 413, 503) reach
no handler and no `before_request` hook, but their answer passes the global `after_request` hooks and gets the global
response headers, so it is counted like any other. The hooks see a request with its method, URL, query, headers and
address and an empty body; what a `before_request` hook would have prepared is not there. Hooks with a path do not
run. When a hook fails, the refusal goes out as the hook before it left it, with its status, and the log has one
entry.

**Streamed bodies.** A POST, PUT or PATCH route registered with
`body_stream=BodyStreamPolicy(max_bytes=..., max_concurrent=...)` reads `request.body_stream`: `await read()` for a raw
body or the current part, `await next_part()` for the next `BodyPart` (`name`, `filename`, `content_type`).

- Nothing is read before the first `read()` or `next_part()`, which also takes one of the route's `max_concurrent`
  places. The server holds about 1 MiB ahead of the handler; one `read()` returns at most 256 KiB.
- A failure is a `robyn.BodyStreamError` with `status_code` and `code`: `PAYLOAD_TOO_LARGE` 413, `LENGTH_REQUIRED` 411,
  `UPLOAD_BUSY` 503, `INVALID_REQUEST_BODY` 400. The application shapes the answer and sets the pace.
- A raw body needs `Content-Length` unless the policy says `length_required=False`, and fails when it ends short. A
  multipart body is complete only at its closing boundary.
- An answer sent while the body is unread closes the connection in stages, as above.

## Hooks and handlers

The request becomes a Python object once, and every hook and the handler get that object; the response does the same
for the `after_request` hooks. What a phase changes is visible to the later ones. `request.query_params` is one object
too: reading it once copied all parameters, so a change was lost and a loop over 8,000 of them took 3.5 s. A hook may
still return another request, or any object with the attributes of one. The body of a response becomes a `str` or
`bytes` only when a hook reads `response.description`. Sync hooks in a row run under one GIL acquisition. `Headers`
holds a map of two shards instead of four per CPU core.

`Request.body_bytes`, read-only, gives the bytes of the body as they were sent; give this one to a JSON parser.
`Request.body` is the same `str` or `bytes` as in Robyn 0.88.0, but the text is made when it is read first, on the
event loop, and takes the place of the bytes. Reading `body` first and `body_bytes` after it therefore costs both
ways. What a hook writes to `body` shows in both.

A response has headers of its own. `Response`, `StreamingResponse` and `FileResponse` copy the `Headers` object they
are given, and so does `response.headers = ...`; `Request` does the same with its headers and query parameters. Robyn
0.88.0 kept the object itself, so an application that made all its answers from one collected on it what each request
had set, a cookie of another client for example, and sent it with every later answer. Changing `response.headers`
works as before; changing the object the response was made of no longer changes the response. `Headers.copy()` makes a
copy by hand. The dicts of a `Request` that an application builds, its path parameters and form data, stay the ones it
gave.

`set_cookie`, `cookies.set`, `cookies[...] = ...` and `cookies.delete` raise `ValueError` for a `;` or a control
character in the name, value, path or domain, and for a name that is empty or holds `=`. Robyn 0.88.0 sent them as
they were: a value with `; Domain=...` in it gave the cookie that domain, and one with a line break turned the whole
answer into a 500. Everything else is sent byte for byte as before, also what RFC 6265 leaves out and browsers take, a
space or a quote.

A hook with a path runs for every HTTP method, and on a `SubRouter` its path is relative to the prefix, as the path of
a route is; Robyn 0.88.0 ran it for GET only and ignored the prefix, so a guard on a path let the other requests pass.
Every hook whose path matches runs: the global ones first, then those with a path, in the order they were added. A
hook of `/admin/settings` therefore never takes the place of the one of `/admin/:id`. `path_params` holds the names of
all paths that matched. A path that cannot be a route raises `ValueError` at the start.

A server thread keeps one Python thread state for its whole life. A thread-local of Python code therefore outlives the
request, as on any Python thread; a context variable does not, because each request runs in its own `contextvars.Context`.

Measured 2026-12-24 with eight hooks, 16 connections, one process, on a 48-core machine:

| Request | Before | After |
| --- | ---: | ---: |
| GET, requests/s | 5,100 | 24,900 |
| GET, CPU per request | 214 us | 53 us |
| Another request's longest wait during ten 24 MiB bodies | 675 ms | 91 ms |

Measured 2026-12-30, one process on two cores, CPU per POST of a JSON body that the handler parses:

| Body | `body` before | `body` now | `body_bytes` | 404 before | 404 now |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2 KiB | 35 us | 36 us | 35 us | 13 us | 13 us |
| 100 KiB, ASCII | 97 us | 135 us | 92 us | 36 us | 29 us |
| 100 KiB, Russian | 261 us | 314 us | 128 us | 125 us | 27 us |
| 1 MiB, ASCII and one emoji | 3,650 us | 3,670 us | 770 us | 530 us | 190 us |

A request at work with the last of these bodies holds 6 MiB when it read `body` and 2 MiB when it read `body_bytes`.

**A client that leaves early.** A request runs to its end whether its client waits or not, and the `after_request`
hooks run once, with the answer of the handler. actix drops a request whose connection was reset; the rest of it then
goes on as a task of its own. Only a worker that stops, 30 s after the signal to do so, cuts the requests it still
has, and the log says so for each.

Tried and left out: mimalloc as the allocator, within 5% of glibc.

## Response streams

One task on the event loop runs an async generator and pushes its chunks into a channel, so a waiting stream costs no
thread. Before, each held one, and actix gives a worker 512 threads divided by the CPU cores.

- The generator may be 16 chunks ahead of its client, then it waits.
- All steps share one task and one context, so `asyncio.timeout` and context variables work across a `yield`.
- A sync generator still blocks a thread while it works.
- A waiting stream looks at its socket once a second and ends when the client has closed its side, as nginx, Go and
  Node do. An abandoned stream cancels the task and closes the generator on its own loop. A client that leaves while
  the generator already cleans up does not cancel the cleanup.
- A generator always starts. When the client was gone before that, it is started and cancelled at its first wait, or
  closed at its first `yield`, as if the client had left a moment later; a sync one takes one step and is closed.
  `aclose()` alone runs none of the cleanup of a generator that never started, so an application would need a second
  way to give back what it took for the stream. A generator that ends before it waits or yields has its first wait in
  the cleanup itself, and it is that one which is cancelled.
- `aiter(response.content)` returns the async generator behind a `StreamingResponse`. A wrapper around a stream must
  stay async: a synchronous one puts the stream back on a thread.
- A stream gets `Cache-Control: no-cache, no-store, must-revalidate`, `Pragma: no-cache` and `Expires: 0` only when
  neither the application nor its global response headers set a `Cache-Control`, and `X-Accel-Buffering: no` unless it
  is set. No header is sent twice. Robyn 0.88.0 added all of them to every stream, so no browser kept a streamed file.

Measured 2026-12-25, one process: 20 streams with 400 events each went from 18,000 to 412,000 events/s, and from 86 to
5 us of CPU per event. Of 40 streams that wait at once, 20 got their first event before and 40 after.

## WebSockets

`actix-web-actors` is deprecated, so a connection is served without actors, by `actix-ws`: a task reads the client's
frames into the handler's inbox, the response body takes the queued messages when the socket has room for them, and
the clients of a route share a registry. The Python API is the one of Robyn 0.88.0.

**What a client sees.**

- A frame that breaks the protocol closes the connection with its code: 1002, 1007 for text that is not UTF-8, 1009 for
  one over the size limit. Robyn 0.88.0 read the broken bytes again for ever, on one CPU core, also after the client had
  left.
- A closing frame is answered with one of the same code, and `close()` sends one after the messages already queued. A
  client of an ordinary route also gets the text `Connection closed` first, as before.
- Only version 13 of the protocol is accepted.

**What a handler sees.**

- `receive()` ends as soon as the client has left or `close()` was called, and then the close handler runs. In Robyn 0.88.0
  it never ended, and the close handler ran five seconds later. The close handler waits for no slow client.
- What a client sent before it left without a closing frame still arrives. `actix-ws` tells that the connection has ended
  before it gives the frames in its buffer, so the reader goes on past that once. Until revision 24 two messages sent right
  before the end were lost in 8 of 60 connections, and in every one whose handler was busy.
- One gap is left: of a client that leaves while more than 32 KiB of its frames wait behind a busy handler, `actix-http`
  drops what it has not handed over yet (`unexpected payload chunk` in the log). 3.25.1 does so too, by its change log.
- A connection leaves nothing behind. Robyn 0.88.0 kept every one in its registry unless the server closed it.
- On an ordinary route, sending puts a message into the client's queue at once, and the queue has no limit; a text of
  `Connection closed` closes nothing.

**Guarded routes.** `Robyn.websocket` takes an optional `upgrade_guard` and `subprotocol`. The async guard receives
the `Authorization` and `DPoP` fields before the upgrade and returns an HTTP status and an opaque identity; only 101
with a valid identity upgrades. A guard that takes longer than 5 s is cancelled, and the client gets 503. The handler
reads it from `upgrade_identity`. A guarded connection accepts complete text frames up to 256 KiB, else it closes with
1003 or 1009. While eight messages wait for the handler, the server reads no more from the client, so TCP holds it
back and memory stays bounded; pings wait as well.

**Sending on a guarded route.** At most 1 MiB waits for one client. `send_text`, `send_bytes`, `send_json` and
`broadcast` wait until there is room, and a message larger than 1 MiB goes out alone. The message is queued in the
last step of the `await`: one that returns has queued it, one that is cancelled, by `asyncio.timeout` for example, has
not and takes no room. The wait ends without an error when the client leaves or `close()` is called, as a send to a
client that has left does. Pongs go before the messages that wait. A broadcast waits for the slowest client.
`sync_send_to` and `sync_broadcast` do not wait and are not counted.

**Left as they were.** An ordinary route queues without a limit what its handler has not read, and drops fragmented
messages. The text a close handler returns reaches nobody.

Measured 2026-12-25, one process:

| | Actors | Now |
| --- | ---: | ---: |
| Echo of 100 bytes, one client, messages/s | 19,563 | 22,954 |
| Echo of 200 KiB, four clients, messages/s | 5,467 | 5,715 |
| Memory after 14,400 short connections | 46 to 104 MiB | 46 to 48 MiB |

Measured 2026-12-30, one process, a handler that sends to one client: messages of 100 bytes went from 40,000 to
370,000 a second, of 20 KB from 36,000 to 100,000, because a send no longer passes two other threads.

## Signals

`start()` keeps a SIGTERM handler the application installed and sets its own only over the default.
