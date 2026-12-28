# frozen_string_literal: true

require_relative "../test_helper"

class AMQPFrameBytesTest < Minitest::Test
  def test_basic_cancel_ok_has_the_frame_size_of_its_payload
    frame = AMQP::Client::FrameBytes.basic_cancel_ok(1, "my-consumer")
    _type, _channel_id, frame_size = frame.unpack(AMQP::Client::FrameBytes::HEADER)

    # A frame is a 7-byte header, the payload and 1 frame end byte
    assert_equal frame.bytesize - 8, frame_size
  end
end
