class ReferenceEvents
  def self.record(action, user)
    return if ENV['REFERENCE_BENCHMARK'] == '1'
    File.open(ENV.fetch("REFERENCE_EVENTS_PATH"), "a") do |file|
      file.flock(File::LOCK_EX)
      file.puts(JSON.generate({"action" => action, "user" => user}))
    end
  end
end
