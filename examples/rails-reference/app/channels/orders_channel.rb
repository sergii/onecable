class OrdersChannel < ApplicationCable::Channel
  def subscribed
    return reject unless params["owner"] == current_user

    stream_from "orders:#{current_user}"
    stream_from "notifications:#{current_user}"
    ReferenceEvents.record("subscribe", current_user)
  end

  def read(data)
    transmit({"owner" => current_user, "action" => "read", "id" => data.fetch("id")})
    ReferenceEvents.record("read", current_user)
  end

  def stop_notifications
    stop_stream_from "notifications:#{current_user}"
  end

  def unsubscribed
    ReferenceEvents.record("unsubscribe", current_user)
  end
end
