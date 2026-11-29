# Persistent Rails publisher: boot once outside the measured fan-out interval.
require_relative "../config/environment"
require "json"
$stdout.sync = true
puts "PUBLISH_READY #{Process.pid}"
STDIN.each_line do |line|
  request = JSON.parse(line)
  if request["command"] == "metrics"
    status = File.read("/proc/self/status")
    times = Process.times
    puts "PUBLISH_METRICS " + JSON.generate(rss_kib: status[/^VmRSS:\s+(\d+)/, 1].to_i, cpu_seconds: times.utime + times.stime)
    next
  end
  ActionCable.server.broadcast(request.fetch("stream"), request.fetch("payload"))
  puts "PUBLISH_ACK #{request.fetch("seq")}"
end
