# frozen_string_literal: true

require_relative "../test_helper"
require "logger"
require "stringio"

# Specs that does not use connection setup/teardown (see client_lifecycle_test.rb)
class AMQPClientLifecycleTest < Minitest::Test
  # Waits for a line that another thread logs, such as the supervisor. A busy CI runner
  # can keep a thread from running for seconds, so the wait is long, and the log is
  # checked once more when a sleep overran the deadline.
  def wait_for_log(io, pattern, timeout: 10) # rubocop:disable Naming/PredicateMethod
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until io.string.match?(pattern)
      return false if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      sleep 0.01
    end
    true
  end

  def thread_dump(threads)
    threads.map { |t| "#{t.name} #{t.status}\n  #{t.backtrace&.first(8)&.join("\n  ")}" }.join("\n")
  end

  def test_that_it_has_a_version_number
    refute_nil ::AMQP::Client::VERSION
  end

  def test_it_raises_on_connecting_to_unrelated_service
    with_fake_server do |port|
      client = AMQP::Client.new("amqp://guest1:guest2@#{TEST_AMQP_HOST}:#{port}")
      error = assert_raises(AMQP::Client::Error) do
        client.connect
      end
      assert_instance_of AMQP::Client::Error::UnexpectedFrameEnd, error.cause
    end
  end

  def test_it_raises_unexpected_frame_end_when_frame_header_arrives_split
    socket = ChunkedSocket.new("foo", "bar\n") # 7-byte non-AMQP header, split in two
    Socket.stub(:tcp, socket) do
      error = assert_raises(AMQP::Client::Error) do
        AMQP::Client.new("amqp://#{TEST_AMQP_HOST}").connect
      end
      assert_instance_of AMQP::Client::Error::UnexpectedFrameEnd, error.cause
    end
  end

  def test_it_raises_on_bad_credentials
    client = AMQP::Client.new("amqp://guest1:guest2@#{TEST_AMQP_HOST}")
    assert_raises(AMQP::Client::Error) do
      client.connect
    end
  end

  def test_it_can_stop
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}")
    client.stop

    assert client
  end

  def test_stop_closes_connection_borrowed_by_another_thread
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}").start
    borrowed = Queue.new
    release = Queue.new
    borrower = Thread.new do
      client.with_connection do |conn|
        borrowed << conn
        release.pop
      end
    end
    conn = borrowed.pop
    client.stop

    assert_predicate conn, :closed?
  ensure
    release << true
    borrower&.join
  end

  # E.g. a process shutting down while the broker is unreachable, it can take the
  # whole connect_timeout until the connect fails
  def test_stop_does_not_wait_for_a_reconnect
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", reconnect_interval: 0.01).start
    connecting = Queue.new
    release = Queue.new
    connect = client.method(:connect)
    stopper = nil
    late_conn = nil
    client.stub(:connect, lambda { |**opts|
      connecting << true
      release.pop
      late_conn = connect.call(**opts)
    }) do
      client.with_connection(&:close)
      connecting.pop
      stopper = Thread.new { client.stop }

      assert stopper.join(5), "stop waited for the reconnect"
      supervisor = client.instance_variable_get(:@supervisor)
      release << true

      assert supervisor.join(5), "supervisor still running"
      assert_predicate late_conn, :closed?
    end
  ensure
    release << true
    stopper&.join
  end

  def test_stop_ends_the_wait_between_reconnects
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", reconnect_interval: 60).start
    failed = Queue.new
    client.stub(:connect, lambda { |**|
      failed << true
      raise AMQP::Client::Error, "broker down"
    }) do
      client.with_connection(&:close)
      failed.pop
      client.stop

      assert client.instance_variable_get(:@supervisor).join(5), "supervisor still waiting to reconnect"
    end
  end

  # The callback runs on the read loop, which has to be free to receive the close-ok
  def test_stop_in_an_on_cancel_callback
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}").start
    supervisor = client.instance_variable_get(:@supervisor)
    conn = client.with_connection { _1 }
    q = client.queue("test.stop.on_cancel", auto_delete: true)
    q.subscribe(on_cancel: ->(_) { client.stop }) { nil }
    other = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}").connect
    other.channel.queue_delete("test.stop.on_cancel")

    assert supervisor.join(5), "supervisor still running"
    assert_predicate conn, :closed?
  ensure
    other&.close
  end

  def test_stop_returns_when_another_thread_starts_the_client_meanwhile
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}").start
    conn = client.with_connection { _1 }
    close = conn.method(:close)
    stopper = conn.stub(:close, lambda {
      close.call
      client.start
    }) { Thread.new { client.stop }.tap { |t| t.join(5) } }

    refute_predicate stopper, :alive?
    refute(client.with_connection(&:closed?))
  ensure
    client&.stop
    stopper&.join
  end

  def test_restart_while_stop_is_closing_restores_the_consumers
    restored = Queue.new
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", on_connect: ->(_) { restored << true }).start
    restored.pop(timeout: 5)
    q = client.queue("test.restart.while.closing", auto_delete: true)
    consumer = q.subscribe { nil }
    conn = client.with_connection { _1 }
    close = conn.method(:close)
    conn.stub(:close, lambda {
      client.start
      restored.pop(timeout: 5)
      close.call
    }) { client.stop }

    assert_predicate consumer, :active?
  ensure
    client&.stop
  end

  def test_an_old_supervisor_giving_up_leaves_a_restarted_client_alone
    failed = Queue.new
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", max_retries: 1, on_failed: ->(e) { failed << e }).start
    old_signal = client.instance_variable_get(:@stop_signal)
    client.stop
    client.start

    assert client.send(:give_up_reconnecting?, 1, AMQP::Client::Error.new("broker down"), old_signal)
    assert_predicate client, :started?
    assert_empty failed
  ensure
    client&.stop
  end

  def test_restart_while_the_old_supervisor_is_connecting
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", reconnect_interval: 0.01).start
    old_supervisor = client.instance_variable_get(:@supervisor)
    connecting = Queue.new
    release = Queue.new
    connect = client.method(:connect)
    client.stub(:connect, lambda { |**opts|
      if Thread.current == old_supervisor
        connecting << true
        release.pop
      end
      connect.call(**opts)
    }) do
      client.with_connection(&:close)
      connecting.pop
      client.stop
      client.start
      conn = client.with_connection { _1 }
      release << true

      assert old_supervisor.join(5), "old supervisor still running"
      assert_same(conn, client.with_connection { _1 })
      refute_predicate conn, :closed?
    end
  ensure
    release << true
    client&.stop
  end

  def test_set_connection_name
    skip "slow, polls HTTP mgmt API"
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", connection_name: "foobar")
    client.connect

    req = Net::HTTP::Get.new("/api/@connections?columns=client_properties")
    req.basic_auth "guest", "guest"
    http = Net::HTTP.new(TEST_AMQP_HOST, 15_672)
    connection_names = []
    100.times do
      sleep 0.1
      res = http.request(req)

      assert_instance_of Net::HTTPOK, res.class
      connection_names = JSON.parse(res.body).map! { |conn| conn.dig("client_properties", "@connection_name") }
      break if connection_names.include? "foobar"
    end

    assert_includes connection_names, "foobar"
  end

  def test_it_can_set_channel_max
    connection = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", channel_max: 1).connect

    assert connection.channel
    assert_raises(AMQP::Client::Error) do
      connection.channel
    end
  ensure
    connection&.close
  end

  def test_logger_emits_connected_and_disconnected_on_start_stop
    io = StringIO.new
    logger = Logger.new(io)
    logger.formatter = ->(severity, _time, _progname, msg) { "#{severity} #{msg}\n" }

    threads = Thread.list
    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", logger:).start
    client.stop
    # The supervisor thread logs the disconnect, if it never does, show where that thread is
    message = -> { "missing disconnected log: #{io.string.inspect}\n#{thread_dump(Thread.list - threads)}" }

    address = /\[\S+:\d+ -> \S+:\d+\]/

    assert wait_for_log(io, /^INFO AMQP::Client#{address}: connected$/), "missing connected log: #{io.string.inspect}"
    assert wait_for_log(io, /^WARN AMQP::Client#{address}: disconnected$/), message
  end

  def test_logger_prefix_includes_name_from_uri
    io = StringIO.new
    logger = Logger.new(io)
    logger.formatter = ->(severity, _time, _progname, msg) { "#{severity} #{msg}\n" }

    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}?name=my-worker", logger:).start
    client.with_connection { _1 }
    client.stop

    assert wait_for_log(io, /AMQP::Client\[my-worker\]: connected/),
           "missing named connect log: #{io.string.inspect}"
  end

  def test_logger_prefix_uses_name_keyword_over_uri
    io = StringIO.new
    logger = Logger.new(io)
    logger.formatter = ->(severity, _time, _progname, msg) { "#{severity} #{msg}\n" }

    client = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}?name=from-uri", name: "from-kwarg", logger:).start
    client.with_connection { _1 }
    client.stop

    assert wait_for_log(io, /AMQP::Client\[from-kwarg\]: connected/),
           "missing named connect log: #{io.string.inspect}"
  end

  def test_log_name_is_the_socket_address_pair_without_name
    connection = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}").connect

    assert_match(/\A\S+:\d+ -> \S+:\d+\z/, connection.log_name)
  ensure
    connection&.close
  end

  def test_empty_name_falls_back_to_address_and_program_name
    assert_equal $PROGRAM_NAME, sent_connection_name("amqp://#{TEST_AMQP_HOST}?name=", name: "")
    connection = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}?name=").connect

    assert_match(/ -> /, connection.log_name)
  ensure
    connection&.close
  end

  def test_connection_reads_name_from_uri
    connection = AMQP::Client::Connection.new("amqp://#{TEST_AMQP_HOST}?name=raw-1")

    assert_equal "raw-1", connection.log_name
  ensure
    connection&.close
  end

  def test_name_must_be_a_string
    error = assert_raises(ArgumentError) { AMQP::Client.new("amqp://#{TEST_AMQP_HOST}", name: :worker) }

    assert_match(/Symbol/, error.message)
  end

  def test_connection_name_must_be_a_string
    error = assert_raises(ArgumentError) { AMQP::Client::Connection.new("amqp://#{TEST_AMQP_HOST}", name: 123) }

    assert_match(/Integer/, error.message)
  end

  def test_connection_name_defaults_to_name
    assert_equal "worker-1", sent_connection_name("amqp://#{TEST_AMQP_HOST}?name=worker-1")
    assert_equal "worker-2", sent_connection_name("amqp://#{TEST_AMQP_HOST}", name: "worker-2")
  end

  def test_connection_name_wins_over_name_and_falls_back_to_program_name
    assert_equal "explicit", sent_connection_name("amqp://#{TEST_AMQP_HOST}?name=worker-3",
                                                  connection_name: "explicit")
    assert_equal $PROGRAM_NAME, sent_connection_name("amqp://#{TEST_AMQP_HOST}")
  end

  private

  def sent_connection_name(uri, **)
    original = AMQP::Client::FrameBytes.method(:connection_start_ok)
    sent = nil
    spy = lambda do |response, properties|
      sent = properties[:connection_name]
      original.call(response, properties)
    end
    AMQP::Client::FrameBytes.stub(:connection_start_ok, spy) do
      AMQP::Client.new(uri, **).connect.close
    end
    sent
  end
end
