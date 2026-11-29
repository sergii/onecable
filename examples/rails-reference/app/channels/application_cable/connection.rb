module ApplicationCable
  class Connection < ActionCable::Connection::Base
    identified_by :current_user

    def connect
      # Fixed fixture identities are intentionally restricted to local integration tests.
      header_token = request.headers["X-Reference-Token"]
      cookie_token = request.cookies["reference_token"]
      reject_unauthorized_connection if header_token && cookie_token && header_token != cookie_token
      token = header_token || cookie_token
      self.current_user = {"fixture-alice" => "alice", "fixture-bob" => "bob"}[token]
      reject_unauthorized_connection unless current_user
      ReferenceEvents.record("connect", current_user)
    end

    def disconnect
      ReferenceEvents.record("disconnect", current_user)
    end
  end
end
