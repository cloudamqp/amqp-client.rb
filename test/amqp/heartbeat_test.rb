# frozen_string_literal: true

require_relative "../test_helper"

class AMQPHeartbeatTest < Minitest::Test
  def test_client_stays_alive_by_heartbeats
    connection = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", heartbeat: 1).connect
    sleep 3 # longer than the client waits for the broker before closing

    refute_predicate connection, :closed?, "Client should stay open while receiving heartbeats"
  ensure
    connection&.close
  end

  # A broker that's gone, or hung, doesn't even send heartbeats
  def test_connection_closes_when_the_broker_goes_silent
    server, broker = silent_broker
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC) # before connect, as the monitoring starts in it
    connection = AMQP::Client.new("amqp://127.0.0.1:#{server.addr[1]}", heartbeat: 1).connect
    sleep 0.05 until connection.closed? || Process.clock_gettime(Process::CLOCK_MONOTONIC) - started > 10
    closed_after = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
    broker.kill.join # a connection still open then closes for another reason, instead of hanging below

    assert_operator closed_after, :>=, 2, "Closed before two heartbeat timeouts"
    error = assert_raises(AMQP::Client::Error::ConnectionClosed) { connection.channel }
    assert_match "heartbeat timeout", error.message
  ensure
    broker&.kill&.join
    server&.close
  end

  # A publish stuck on a full socket holds the write lock, and the monitoring
  # mustn't wait for it, or it never notices that the broker is gone
  def test_stuck_publish_fails_when_the_broker_goes_silent
    server, broker = silent_broker(channels: 1)
    channel = AMQP::Client.new("amqp://127.0.0.1:#{server.addr[1]}", heartbeat: 1).connect.channel
    publisher = Thread.new do
      channel.basic_publish "x" * 32_000_000, exchange: "", routing_key: "q" # more than the socket buffers hold
    rescue AMQP::Client::Error => e
      e
    end
    publisher.join(10)
    broker.kill.join # a publish still stuck then fails for another reason, instead of hanging below

    assert_kind_of AMQP::Client::Error::ConnectionClosed, publisher.value
    assert_match "heartbeat timeout", publisher.value.message
  ensure
    broker&.kill&.join
    server&.close
  end

  # A heartbeat can be what gets stuck, when earlier writes just filled the socket
  def test_connection_closes_when_a_heartbeat_is_stuck
    server, broker = silent_broker
    connection = AMQP::Client.new("amqp://127.0.0.1:#{server.addr[1]}", heartbeat: 1).connect
    connection.stub(:send_heartbeat, -> { connection.write_bytes("x" * 32_000_000) }) do
      200.times { connection.closed? ? break : sleep(0.05) }
    end
    broker.kill.join # a connection still open then closes for another reason, instead of hanging below

    error = assert_raises(AMQP::Client::Error::ConnectionClosed) { connection.channel }
    assert_match "heartbeat timeout", error.message
  ensure
    broker&.kill&.join
    server&.close
  end

  # Nothing is read while a callback runs on the read loop, which doesn't mean that
  # the broker is silent
  def test_connection_stays_open_during_a_slow_callback
    server, broker = fake_broker do |socket|
      send_blocked(socket)
      loop do
        sleep 0.4
        socket.write heartbeat_frame
      end
    end
    connection = AMQP::Client.new("amqp://127.0.0.1:#{server.addr[1]}", heartbeat: 1).connect
    called = Queue.new
    connection.on_blocked do
      sleep 3 # longer than the client waits for the broker before closing
      called << connection.closed?
    end

    closed = called.pop(timeout: 10)

    refute_nil closed, "The callback wasn't called"
    refute closed, "Closed during the callback"
  ensure
    broker&.kill&.join
    server&.close
  end

  # A publish the broker doesn't read holds the write lock, and the read loop waits for it
  # to answer a basic.cancel. It doesn't see the broker's heartbeats then.
  def test_connection_stays_open_when_a_reply_waits_for_a_blocked_publish
    # On JRuby 10 such a publish never finishes, not even when the broker reads again
    skip "a write blocked during a read hangs on JRuby" if RUBY_ENGINE == "jruby"

    server, broker = fake_broker(channels: 1) do |socket|
      sleep 0.5 # let the publish fill the socket
      socket.write method_frame(60, 30, "\x03tag\x00", 1) # basic.cancel
      10.times do
        socket.write heartbeat_frame
        sleep 0.4
      end
      IO.copy_stream(socket, File::NULL) # the publish goes through
    end
    connection = AMQP::Client.new("amqp://127.0.0.1:#{server.addr[1]}", heartbeat: 1).connect
    channel = connection.channel
    publisher = Thread.new { channel.basic_publish("x" * 32_000_000, exchange: "", routing_key: "q") }

    assert publisher.join(10), "The publish didn't finish"
    refute_predicate connection, :closed?
  ensure # rubocop:disable Minitest/SkipEnsure
    broker&.kill&.join
    server&.close
  end

  def test_connection_closes_when_the_broker_goes_silent_while_a_reply_waits
    skip "polling a socket during a blocked write hangs on JRuby" if RUBY_ENGINE == "jruby"

    server, broker = fake_broker(channels: 1) do |socket|
      sleep 0.5 # let the publish fill the socket
      socket.write method_frame(60, 30, "\x03tag\x00", 1) # basic.cancel
      sleep
    end
    connection = AMQP::Client.new("amqp://127.0.0.1:#{server.addr[1]}", heartbeat: 1).connect
    channel = connection.channel
    publisher = Thread.new do
      channel.basic_publish("x" * 32_000_000, exchange: "", routing_key: "q")
    rescue AMQP::Client::Error => e
      e
    end

    assert publisher.join(10), "The publish is still blocked"
    assert_match(/heartbeat timeout/, publisher.value.message)
  ensure # rubocop:disable Minitest/SkipEnsure
    broker&.kill&.join
    server&.close
  end

  def test_connection_stays_open_while_a_large_frame_arrives_slowly
    server, broker = fake_broker do |socket|
      send_blocked(socket) # one frame first, so that the next one is all that arrives
      socket.write [3, 1, 131_064].pack("C S> L>")
      loop do
        socket.write "x" * 100
        sleep 0.2
      end
    end
    connection = AMQP::Client.new("amqp://127.0.0.1:#{server.addr[1]}", heartbeat: 1).connect
    connection.on_blocked { |_| nil }
    sleep 3.7 # longer than the client waits for the broker before closing

    refute_predicate connection, :closed?
  ensure
    broker&.kill&.join
    server&.close
  end

  def test_failed_handshake_leaves_no_heartbeat_threads
    server = TCPServer.new("127.0.0.1", 0)
    broker = Thread.new do
      socket = server.accept
      tune(socket)
    ensure
      socket&.close
    end
    assert_raises(AMQP::Client::Error) do
      AMQP::Client.new("amqp://127.0.0.1:#{server.addr[1]}", heartbeat: 1).connect
    end

    refute(Thread.list.any? { |t| t.name&.match?(/\Aamqp\.heartbeat.*:#{server.addr[1]}/) })
  ensure
    broker&.join
    server&.close
  end

  # Closing waits for the broker's close-ok, which a broker that's gone never sends
  def test_close_returns_when_the_broker_goes_silent
    server, broker = silent_broker
    connection = AMQP::Client.new("amqp://127.0.0.1:#{server.addr[1]}", heartbeat: 1).connect
    closer = Thread.new { connection.close }

    refute_nil closer.join(10), "Close didn't return"
  ensure
    broker&.kill&.join # a close still waiting then returns
    closer&.join
    server&.close
  end

  # The broker only sees what the client sends, so a consumer that never writes
  # (no_ack) still has to send heartbeats while messages keep arriving
  def test_receiving_consumer_sends_heartbeats
    consumer = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", heartbeat: 1).connect
    ch = consumer.channel
    q = ch.queue_declare ""
    ch.basic_consume(q.queue_name, no_ack: true) { |_msg| nil }
    publisher = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}").connect.channel
    heartbeats_sent = 0
    consumer.stub(:send_heartbeat, -> { heartbeats_sent += 1 }) do
      # Wait on the count rather than a fixed time, heartbeat ticks drift
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 5
      while heartbeats_sent < 2 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
        publisher.basic_publish "x", exchange: "", routing_key: q.queue_name
        sleep 0.1
      end
    end

    assert_operator heartbeats_sent, :>=, 2
  ensure
    publisher&.connection&.close
    consumer&.close
  end

  def test_no_heartbeat_when_disabled
    connection = AMQP::Client.new("amqp://localhost", heartbeat: 0).connect
    heartbeat_sent = false
    connection.stub(:send_heartbeat, -> { heartbeat_sent = true }) do
      sleep 1 # Wait to see if any heartbeats are sent

      refute heartbeat_sent, "No heartbeat frames should be sent when heartbeat is disabled"
    end
  ensure
    connection&.close
  end

  private

  # A broker that neither reads nor writes anything after the handshake
  def silent_broker(channels: 0)
    fake_broker(channels:) { sleep }
  end

  # A broker that completes the handshake, with heartbeats, opens channels, and
  # then runs the block with the socket
  def fake_broker(channels: 0)
    server = TCPServer.new("127.0.0.1", 0)
    broker = Thread.new do
      socket = server.accept
      tune(socket)
      2.times { read_frame(socket) } # tune-ok, open
      socket.write method_frame(10, 41, "\x00") # open-ok
      channels.times do
        channel_id = 0
        channel_id = read_frame(socket) while channel_id.zero? # skips heartbeats
        socket.write method_frame(20, 11, [0].pack("L>"), channel_id) # channel open-ok
      end
      yield socket
      sleep
    ensure
      socket&.close
    end
    [server, broker]
  end

  def send_blocked(socket)
    sleep 0.2 # let the test set its callback
    socket.write method_frame(10, 60, "\x05alarm")
  end

  def heartbeat_frame
    [8, 0, 0, 206].pack("C S> L> C")
  end

  # The start of the handshake, up to connection.tune
  def tune(socket)
    socket.read(8) # protocol header
    socket.write method_frame(10, 10, [0, 9, 0, 5, "PLAIN", 5, "en_US"].pack("C C L> L> a* L> a*")) # start
    read_frame(socket) # start-ok
    socket.write method_frame(10, 30, [2047, 131_072, 1].pack("S> L> S>")) # tune
  end

  def method_frame(class_id, method_id, args, channel_id = 0)
    payload = [class_id, method_id].pack("S> S>") + args
    [1, channel_id, payload.bytesize].pack("C S> L>") + payload + "\xCE".b
  end

  # @return [Integer] The frame's channel
  def read_frame(socket)
    _type, channel_id, size = socket.read(7).unpack("C S> L>")
    socket.read(size + 1)
    channel_id
  end
end
