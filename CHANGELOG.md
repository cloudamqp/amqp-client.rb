## [Unreleased]

## [2.4.0] - 2026-12-29

- Added: `wait: true` on `Client#subscribe` and `Queue#subscribe` returns an inactive consumer that subscribes once the queue is no longer in exclusive use, instead of raising `AccessRefused` (#134)
- Added: `Consumer#active?`, false while a consumer waits for its queue or for a reconnect
- Changed: `Consumer#tag` is nil while a consumer subscribed with `wait: true` waits for its queue, as the broker only assigns a tag once it accepts the consumer. Consumers subscribed without it always have a tag
- Added: `Error::AccessRefused#exclusive_use?` and `Error::ChannelClosed#reason`
- Fixed: consumers that can't be resubscribed after a reconnect call their `on_cancel` and are logged at error level, instead of being dropped with only a warning. Consumers subscribed with `wait: true` wait for their queue instead
- Added: `name:` option on `AMQP::Client.new`, same as `?name=` in the URL. `name:` wins if both are set
- Changed: `name` is the default `connection_name` sent to the broker, so the name in your logs and in the management UI match. `connection_name:` still wins, and `$PROGRAM_NAME` is the fallback when neither is set
- Changed: Without a name, the lifecycle log prefix is the socket's local and remote address, e.g. `AMQP::Client[10.0.0.5:47182 -> 10.0.0.9:5672]`, so 2 unnamed clients in one process log differently. RabbitMQ and LavinMQ use the same string for the connection in their broker logs. The `connection_name` client property is unchanged. `Connection#log_name` returns it
- Improved: The socket is read in 64 KiB chunks and frames are sliced out of that buffer, instead of three reads (header, payload, frame end) per frame
- Improved: A message body that fits in one frame is copied out of the read buffer in one step, and larger bodies frame by frame, instead of going through a `StringIO`
- Improved: Frames, message properties and header tables are decoded with fewer allocations, properties are skipped entirely when none are set
- Improved: Acking, and any other single-frame write, is about 1.7x faster on CRuby. It is written with `write_nonblock`, which does not release the GVL, so the consumer no longer hands over to the read loop thread on every ack
- Improved: Publishing writes the body as is, instead of first copying it into a body frame
- Fixed: Connecting failed with `UnexpectedFrameEnd` when the network split a frame of the handshake between two reads
- Fixed: `Client#stop` didn't close the connection while another thread was using it (e.g. mid-publish), or right after `#start`, leaving it open with its consumers, which kept e.g. an exclusive consumer from being taken over (#136). `#stop` now always closes the connection, and returns once the supervisor has exited, except during a reconnect or in a callback on the read loop, where it returns at once. Operations that other threads have in flight raise `ConnectionClosed`
- Fixed: A message or reply that arrived for a channel that had just been closed by the client, or by `Connection#close`, ended the read loop, which dropped the whole connection without a word. `Connection#close` could then raise `ConnectionClosed`

## [2.3.0] - 2026-12-28

- Added: Clients can be used in Ractors other than the main one. They use a frozen copy of the class-level configuration, renewed on every change, and raise an error naming any registered parser or coder that isn't shareable
- Fixed: Connecting from a Ractor other than the main one failed in the handshake, reading `$PROGRAM_NAME` and the not fully frozen `CLIENT_PROPERTIES`
- Changed: The built-in parsers and coders are frozen, so they can be shared between Ractors, and the JSON parser serializes with `JSON.generate` instead of `JSON.dump`, which in json < 3 reads global options
- Fixed: Heartbeats are now sent by idle connections and by connections that only receive, e.g. a `no_ack` consumer. Received frames, including the broker's own heartbeats, counted as activity, so such a connection rarely or never sent heartbeats and could be closed by the broker for missing them
- Fixed: Header table fields of type `s` and `u` (16-bit integers) were decoded with native instead of network byte order, and `x` (byte array) returned the length prefix instead of the bytes
- Added: With heartbeats, the connection is closed when nothing has been received from the broker for two heartbeat timeouts, which also ends a `Connection#close` or `Client#stop` waiting for the broker's reply. Before, nothing noticed a broker that was hung, and the client's own heartbeats kept TCP keepalive from noticing one that was unreachable
- Fixed: A publish on a channel in confirm mode that raised while encoding, e.g. on an unsupported header value, left behind a delivery tag the broker never confirmed. Every later `wait_for_confirms` on the channel, and so `Client#publish`, then blocked forever
- Fixed: Integer header/argument values outside the signed 32-bit range were encoded as 32-bit, silently wrapping (e.g. `2**31` arrived as `-2**31`, and large negative values like `-(2**53 - 1)` arrived corrupted). Integers now use the smallest signed integer type (32- or 64-bit) that holds them, and encoding raises `ArgumentError` for integers outside the signed 64-bit range instead of sending a wrapped value
- Fixed: A `basic.cancel` from the broker that asks for a reply raised `TypeError` on the read loop and closed the connection. The client now answers with `basic.cancel-ok` on the channel of the consumer, in a frame with the right size (#172)

## [2.2.0] - 2026-08-31

- Added: `Client#queue(nil)` and `Client#queue("")` declare a server-named queue and return a `Queue` with the broker-assigned name.
- Added: `consumer_tag:` keyword argument on `Client#subscribe` and `Queue#subscribe`; pass nil or "" to let the broker generate the tag.
- Added: `on_connect:` constructor option for `AMQP::Client`. The callback runs with the client after each successful supervised connection or reconnection, after consumer recovery.
- Added: `max_retries:` and `on_failed:` constructor options for `AMQP::Client`. When `max_retries:` is set, the supervisor gives up and calls `on_failed:` with the triggering error after that many consecutive failed reconnect attempts, instead of retrying forever.

## [2.1.0] - 2026-06-23

- Changed: Dropped support for Ruby 3.2 (now requires Ruby >= 3.3).
- Fixed: A malformed frame end during the connection handshake (e.g. connecting to a non-AMQP service) now raises the intended `Error::UnexpectedFrameEnd` instead of a `NameError` from a mistyped constant, which previously surfaced as a confusing `invalid handshake (uninitialized constant AMQP::Client::Error::UnexpectedFrameTypeEnd)` message
- Fixed: The handshake now buffers the full 7-byte frame header before parsing it. On JRuby the header could arrive split across reads, leaving `frame_size` nil and raising `NoMethodError` ("undefined method '+' for nil") instead of `UnexpectedFrameEnd` when connecting to a non-AMQP service
- Fixed: `Channel#wait_for_confirms` no longer hangs when the broker closes the channel (e.g. a publish to a missing exchange) right before the publishing thread starts waiting. The closed-channel check now runs before the condition-variable wait, so the wakeup from `#closed!` can't be lost. This resolves a flaky `ChannelClosed`-expected timeout that surfaced on truffleruby, whose threads run truly in parallel.
- Fixed: When the read loop exits on an abrupt socket close (no channel/connection close frame from the broker), open channels are now marked closed, so callers blocked in `#wait_for_confirms` or awaiting a broker reply raise `ConnectionClosed` instead of hanging forever.
- Fixed: An ack/nack for a delivery tag the channel isn't tracking (a duplicate, out-of-order, or broker quirk) is now ignored instead of raising. The previous bare `RuntimeError` ran on the read loop thread, tearing down the connection — and, under the high-level supervisor, aborting the whole process.
- Fixed: `Consumer#cancel` now closes the dedicated channel opened by `subscribe`, preventing a channel leak on long-lived connections that subscribe/cancel repeatedly (#81)
- Fixed: Consumer threads no longer crash with `ConnectionClosed`/`ChannelClosed` when the connection or channel closes while a delivery is being processed (e.g. an ack/reject/publish racing a shutdown); the consumer now stops quietly. Previously surfaced as a flaky error on JRuby/TruffleRuby, whose threads run truly in parallel.
- Added: `logger:` option on `AMQP::Client.new` that emits info/warn lifecycle messages for connect, reconnect, and disconnect in the supervised `#start` loop. The prefix uses `?name=` from the URL when present.
- Added: Every thread the library spawns (read_loop, heartbeat, consumer workers, on_return, supervisor, reconnect_setup) now gets a descriptive `Thread#name`. When the URL includes `?name=`, that identifier is embedded in each thread's name too, matching the lifecycle log prefix.

## [2.0.1] - 2025-11-18

- Fixed: Ensure closing channels on basic get high level api (#73)
- Improved: Clean up migration guide
- Added: GitHub release notes for v2.0.0

## [2.0.0] - 2025-10-27

- **BREAKING CHANGE**: Refactored public API to use keyword arguments for improved clarity and consistency
  - All methods now use keyword arguments instead of positional arguments (e.g., `publish(body, exchange:, routing_key:)`)
- **BREAKING CHANGE**: `Channel#basic_subscribe` methods now return `Connection::Channel::ConsumeOk` for better consumer response handling
- **BREAKING CHANGE**: `Connection::Channel::QueueOk` converted from `Struct` to `Data` class
- **BREAKING CHANGE**: Direct exchange default name changed from empty string to "amq.direct" for API consistency
- **BREAKING CHANGE**: Client exchange convenience methods renamed to `$type_exchange`, e.g. `direct_exchange` for improved clarity
- **BREAKING_CHANGE**: `Client#subscribe` and `Queue#subscribe` now return a `Consumer` which can be cancelled.
- Added: `Queue#subscribe` now handles ack and rejects automatically
- Added: RPC API
- Added: Support `no_wait` argument in `#basic_consume`
- Added: `Client#started?` to check if `start` has already been called and made `Clinet#start` idempotent
- Added: Automatic message encoding/serialization for high level API (built-in JSON, Marshal etc. via codec registry)
- Added: Support for default `content_type` and `content_encoding` at class and instance level (automatically applied to published messages unless explicitly overridden)
- Added: `AMQP::Client.configure` block pattern for unified class-level configuration
- Added: `Queue#get` and `Client#get` methods for polling messages from queues as an alternative to subscribe
- Added: `passive` parameter to queue declaration for checking queue existence without creating it
- Added: `exclusive` parameter to queue method and subscribe
- Added: `Message#delivery_info` struct for easier access to delivery metadata (exchange, routing_key, delivery_tag, redelivered, consumer_tag)
- Changed: Disabled nagle's algorithm
- Fixed: Running minitest with `--verbose` flag no longer causes TypeError
- Fixed: `Clinet#start` is now thread-safe
- Fixed: `wait_for_confirms` handles NACKs and actually returns the promised success bool

## [1.2.1] - 2025-09-15

- Added: Convenience methods for creating exchange types: `fanout()`, `direct()`, `topic()`, and `headers()`
- Added: Support for binding with high level objects (Exchange and Queue objects can now be passed as binding sources)
- Fixed: Bug where a client without any connection could not be closed properly

## [1.2.0] - 2025-09-10

- Fixed: `Connection#channel` wasn't thread-safe
- Added: Support for heartbeats

## [1.1.7] - 2024-05-12

- Support for Connection.update-secret
- Allow sub-second connect_timeout
- Fixed: undefinied variable if message was returned and no on_return block was set

## [1.1.6] - 2024-03-26

- Fixed: Channel#wait_for_confirms now waits for all confirms, in a thread safe way
- Changed: When server sends Connection.blocked the client isn't write blocked anymore, and can continue consume for instance. However, the on_blocked/unblocked callbacks should be used and manually stop publishing as the server otherwise will stop reading from the client socket.

## [1.1.5] - 2024-03-15

- Fixed: Correctly reference the `UnexpectedFrameEnd` exception

## [1.1.4] - 2021-12-27

- Fixed: Ruby 3.1.0 compability, StringIO have to be required manually

## [1.1.3] - 2021-11-04

- Fixed: Reraise SystemcallError in connect so that reconnect works
- Fixed: Keepalive support in OS X
- Added: Make keepalive settings configurable (eg. amqp://?keepalive=60:10:3)

## [1.1.2] - 2021-10-15

- Added: Support for JRuby and TruffleRuby

## [1.1.1] - 2021-09-15

- Added: Examples in the documentation
- Added: Faster Properties and Table encoding and decoding

## [1.1.0] - 2021-09-08

- Fixed: Due to a race condition publishers could get stuck waiting for publish confirms
- Change: Message, ReturnMessage and Properties are now classes and not structs (for performance reasons)
- Added: Ruby 2.6 support
- Added: RBS signatures in sig/amqp-client.rbs

## [1.0.2] - 2021-09-07

- Changed: Raise ConnectionClosed and ChannelClosed correctly (previous always ChannelClosed)
- Fixed: Respect Connection#blocked sent by the broker, will block all writes/requests

## [1.0.1] - 2021-09-06

- The API is fully documented! <https://cloudamqp.github.io/amqp-client.rb/>
- Fixed: Socket writing is now thread-safe
- Change: Block while waiting for basic_cancel by default
- Added: Can specify channel_max, heartbeat and frame_max as options to the Client/Connection
- Added: Reuse channel 1 to declare high level queues/exchanges
- Fixed: Only wait for exchange_delete confirmation if not no_wait is set
- Fixed: Don't raise if Connection#close detects a closed socket (expected)

## [1.0.0] - 2021-08-27

- Verify TLS certificate matches hostname
- TLS thread-safety
- Assemble Messages in the (single threaded) read_loop thread
- Give read_loop_thread higher priority so that channel errors crop up faster
- One less Thread required per Consumer
- Read exactly one frame at a time, not trying to split/assemble frames over socket reads
- Heafty speedup for message assembling with StringIO
- Channel#queue_declare returns a struct for nicer API (still backward compatible)
- AMQP::Client#publish_and_forget for fast, non confirmed publishes
- Allow Properties#timestamp to be an integer (in addition to Time)
- Bug fix allow Properties#expiration to be an Integer
- Consistent use of named parameters
- High level Exchange API
- Don't try to reconnect if first connect fails
- Bug fix: Close all channels when connection is closed by server
- Raise error if run out of channels
- Improved retry in high level client
- Bug fix: Support channel_max 0

## [0.3.0] - 2021-08-20

- Channel#wait_for_confirms is a smarter way of waiting for publish confirms
- Default connection_name to $PROGRAM_NAME

## [0.2.3] - 2021-08-19

- Improved TLS/AMQPS support

## [0.2.2] - 2021-08-19

- TLS port issue fixed

## [0.2.1] - 2021-08-19

- More arguments to be passed to AMQP::Client::Queue
- Can require with 'amqp-client'

## [0.2.0] - 2021-08-19

- Much improved and with a high level client

## [0.1.0] - 2021-04-13

- Initial release
