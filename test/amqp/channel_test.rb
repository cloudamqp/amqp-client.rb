# frozen_string_literal: true

require_relative "../test_helper"

# Unit tests for Connection::Channel that drive its threading contract
# directly, without a live broker.
class ChannelTest < Minitest::Test
  # Minimal Connection double. #confirm, #confirm_select, #basic_publish,
  # #wait_for_confirms and #closed! only ever call #frame_max and #write_bytes
  # on their connection, so a no-op writer is enough to exercise them.
  class FakeConnection
    def frame_max = 131_072
    def write_bytes(*); end
  end

  # Connection double whose every write fails as if the peer just closed.
  class ClosedConnection
    def frame_max = 131_072
    def write_bytes(*) = raise AMQP::Client::Error::ConnectionClosed.new(200, "")
  end

  # Regression test: a consumer worker thread must not crash when the connection
  # (or channel) closes while it is processing a delivery.
  #
  # The subscribe and rpc_server callbacks ack/reject/publish after handling a
  # message; if a shutdown lands first, those writes raise ConnectionClosed (or
  # ChannelClosed) from inside the worker thread. #consume_loop has to catch it
  # and stop the worker — otherwise the unhandled exception crashes it, fatal
  # under the suite's Thread.abort_on_exception (and a noisy report_on_exception
  # warning in production). This surfaced on JRuby and truffleruby, whose
  # threads run truly in parallel.
  #
  # The worker records any exception that escapes #consume_loop rather than
  # letting it crash the thread, so the assertions are self-contained (they
  # don't depend on the suite's Thread.abort_on_exception or on #join/#value
  # re-raising). With the fix the ConnectionClosed from the ack is swallowed and
  # the worker returns; without it the error escapes and `escaped` is set. The
  # queue is left open with spare capacity, so the worker can only finish by
  # #consume_loop returning on the error, not by running dry — and join's 5s
  # limit flags a regression that hangs on the next pop instead. No broker.
  def test_consume_loop_stops_quietly_when_a_write_races_connection_close
    channel = AMQP::Client::Connection::Channel.new(ClosedConnection.new, 1)
    deliveries = Queue.new
    deliveries.push(:delivery)

    escaped = nil
    worker = Thread.new do
      channel.send(:consume_loop, deliveries, "ctag") { channel.basic_ack(1) }
    rescue StandardError => e
      escaped = e
    end

    assert worker.join(5), "consumer worker didn't stop after the connection closed"
    assert_nil escaped, "consume_loop let #{escaped&.class} escape the worker instead of stopping it"
  end

  # Regression test for a lost-wakeup race in #wait_for_confirms.
  #
  # When the broker closes the channel (e.g. a publish to a missing exchange)
  # the read_loop thread runs #closed!, which broadcasts @unconfirmed_empty.
  # If that broadcast lands *before* the publishing thread starts waiting on
  # the condition variable, the wakeup is lost: @unconfirmed is never emptied,
  # so #wait_for_confirms would block forever. It must instead notice the
  # closed channel and raise.
  #
  # Running #closed! before #wait_for_confirms reproduces the losing
  # interleaving deterministically (no broker, no sleeps). Before the fix this
  # deadlocked (caught here by Timeout); after it, ChannelClosed is raised at
  # once. This race surfaces on truffleruby, whose threads run truly in
  # parallel, far more often than on MRI.
  def test_connection_survives_a_delivery_and_a_reply_to_a_closed_channel(unregistered: false)
    connection = AMQP::Client.new("amqp://#{TEST_AMQP_HOST}").connect
    closed = connection.channel
    q = closed.queue_declare("")
    closed.basic_consume(q.queue_name) { nil }
    closed.closed!(:channel, 200, "", 0, 0) # as when closing, before the broker knows about it
    closed.instance_variable_get(:@consumers).clear if unregistered # closed before the consume-ok
    closed.reply([:queue_purge_ok, 0])

    ch = connection.channel
    ch.basic_publish("late", exchange: "", routing_key: q.queue_name)
    5.times { ch.basic_qos(1) }

    refute_predicate connection, :closed?
  ensure
    connection&.close
  end

  def test_connection_survives_a_delivery_to_a_consumer_that_was_never_registered
    test_connection_survives_a_delivery_and_a_reply_to_a_closed_channel(unregistered: true)
  end

  def test_wait_for_confirms_raises_when_channel_closed_before_waiting
    channel = AMQP::Client::Connection::Channel.new(FakeConnection.new, 1)
    channel.confirm_select(no_wait: true)
    channel.basic_publish("msg", exchange: "missing", routing_key: "rk")

    # Simulate the read_loop handling the broker's channel.close frame: this
    # sets @closed and broadcasts to @unconfirmed_empty with nobody waiting.
    channel.closed!(:channel, 404, "NOT_FOUND - no exchange 'missing'", 60, 40)

    assert_raises(AMQP::Client::Error::ChannelClosed) do
      Timeout.timeout(5, Timeout::Error, "wait_for_confirms blocked: lost wakeup not handled") do
        channel.wait_for_confirms
      end
    end
  end

  # Regression test: a confirm (ack/nack) for a delivery tag we're not tracking
  # — a duplicate, out-of-order, or broker quirk — is logged and ignored, never
  # raised. #confirm runs on the read_loop thread, where a bare RuntimeError
  # would tear down the whole connection (and abort the process under the
  # high-level supervisor, whose rescue only catches AMQP::Client::Error).
  def test_confirm_warns_and_ignores_unknown_delivery_tag
    channel = AMQP::Client::Connection::Channel.new(FakeConnection.new, 1)
    channel.confirm_select(no_wait: true)
    channel.basic_publish("msg", exchange: "x", routing_key: "rk") # tracks tag 1

    # None of these tags are tracked; each must be warned about and skipped, not
    # raised. The unknown nack must also not set @nacked.
    warnings = capture_warnings do
      channel.confirm([:ack, 999, false])  # unknown single ack
      channel.confirm([:nack, 999, false]) # unknown single nack
      channel.confirm([:ack, 999, true])   # unknown multiple ack
    end

    assert_match(/unknown delivery tag 999/, warnings)

    # The genuinely outstanding publish still confirms cleanly afterwards.
    channel.confirm([:ack, 1, false])

    assert channel.wait_for_confirms, "outstanding publish should still confirm successfully"
  end

  # Regression test: a publish that raises while encoding (e.g. an unsupported
  # header value) sends nothing, so it must not track a delivery tag. Otherwise
  # the client's tags run one ahead of the broker's, and #wait_for_confirms
  # blocks forever on a tag that is never confirmed.
  def test_publish_that_fails_to_encode_does_not_track_a_delivery_tag
    channel = AMQP::Client::Connection::Channel.new(FakeConnection.new, 1)
    channel.confirm_select(no_wait: true)

    assert_raises(ArgumentError) do
      channel.basic_publish("bad", exchange: "x", headers: { "unsupported" => :symbol })
    end
    channel.basic_publish("good", exchange: "x") # the broker's delivery tag 1
    channel.confirm([:ack, 1, false])

    Timeout.timeout(5, Timeout::Error, "wait_for_confirms blocked on an untracked delivery tag") do
      assert channel.wait_for_confirms
    end
  end

  private

  # #warn is silenced by the test helper's $VERBOSE = nil; re-enable warnings so
  # the message is emitted, capture $stderr, and restore the previous setting.
  def capture_warnings(&)
    original_verbose = $VERBOSE
    $VERBOSE = false
    capture_io(&).last
  ensure
    $VERBOSE = original_verbose
  end
end
