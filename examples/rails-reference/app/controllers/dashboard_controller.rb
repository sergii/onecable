# Local-only fixture controller; not production authentication.
class DashboardController < ActionController::Base
  protect_from_forgery with: :exception
  before_action :authenticate_fixture, only: [:show, :broadcast]

  def login
    return head :not_found unless %w[alice bob].include?(params[:user])

    cookies[:reference_token] = { value: "fixture-#{params[:user]}", httponly: true, same_site: :lax }
    redirect_to "/dashboard"
  end

  def show
    render :show, layout: false
  end

  def turbo
    path = Gem.loaded_specs.fetch("turbo-rails").full_gem_path + "/app/assets/javascripts/turbo.js"
    send_file path, type: "application/javascript", disposition: "inline"
  end

  def broadcast
    stream = "turbo:#{@owner}"
    action = params[:operation]
    label = ERB::Util.html_escape(params.fetch(:label, "Live order").to_s.first(80))
    case action
    when "append", "prepend"
      Turbo::StreamsChannel.public_send("broadcast_#{action}_to", stream,
        target: "orders", html: %(<li id="live-order">#{label}</li>))
    when "replace"
      Turbo::StreamsChannel.broadcast_replace_to(stream,
        target: "live-order", html: %(<li id="live-order">#{label}</li>))
    when "update"
      Turbo::StreamsChannel.broadcast_update_to(stream, target: "live-order", html: label)
    when "before", "after"
      Turbo::StreamsChannel.public_send("broadcast_#{action}_to", stream,
        target: "live-order", html: %(<li id="#{action}-order">#{label}</li>))
    when "remove"
      Turbo::StreamsChannel.broadcast_remove_to(stream, target: "live-order")
    when "refresh"
      Turbo::StreamsChannel.broadcast_refresh_to(stream)
    else
      return head :bad_request
    end
    head :no_content
  end

  private

  def authenticate_fixture
    @owner = { "fixture-alice" => "alice", "fixture-bob" => "bob" }[cookies[:reference_token]]
    head :unauthorized unless @owner
  end
end
