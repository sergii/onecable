Rails.application.routes.draw do
  get "/dashboard", to: "dashboard#show"
  get "/fixture-login/:user", to: "dashboard#login"
  get "/fixture-assets/turbo.js", to: "dashboard#turbo"
  post "/dashboard/broadcast", to: "dashboard#broadcast"
  get "/up", to: proc { [200, {"content-type" => "text/plain"}, ["ok"]] }
end
