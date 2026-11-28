# Fixture-specific ownership check in addition to Turbo's signature verification.
class PrivateTurboChannel < Turbo::StreamsChannel
  def subscribed
    stream_name = verified_stream_name_from_params
    if stream_name == "turbo:#{current_user}"
      stream_from stream_name
    else
      reject
    end
  end
end
