require "bundler/setup"
require "rails"
require "action_controller/railtie"
require "action_cable/engine"

Bundler.require(*Rails.groups)

module OnecableReference
  class Application < Rails::Application
    config.load_defaults 7.2
    config.eager_load = false
    config.secret_key_base = ENV.fetch("REFERENCE_SECRET_KEY_BASE")
    config.action_cable.allowed_request_origins = ["http://localhost", "http://localhost:8082", "http://localhost:3000"]
    config.action_cable.disable_request_forgery_protection = false
    config.action_cable.url = ENV.fetch("REFERENCE_CABLE_URL", "ws://localhost:8082/cable")
    config.logger = ActiveSupport::Logger.new($stdout)
  end
end
