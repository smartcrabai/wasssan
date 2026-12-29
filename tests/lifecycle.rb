require 'net/http'
require 'open3'
require 'socket'
require 'tempfile'
require 'timeout'

HOST, COMPONENT = ARGV.map { |path| File.expand_path(path) }

def clock
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

def verify(condition, description)
  raise description unless condition
end

def until_ready(seconds, step: 0.05)
  deadline = clock + seconds
  loop do
    result = yield
    return result if result
    raise 'Expected state did not arrive' if clock >= deadline
    sleep step
  end
end

def run_host(component)
  env = { 'WASSSAN_LISTEN' => '127.0.0.1:0', 'WASSSAN_MANAGEMENT_LISTEN' => '127.0.0.1:0',
          'WASSSAN_COMPONENT' => component, 'WASSSAN_HOST' => nil }
  _, output, child = Open3.popen2e(env, HOST)
  line, management = Timeout.timeout(5) { [output.gets, output.gets] }
  port = Integer(line[/\AListening on 127\.0\.0\.1:(\d+)\s*\z/, 1])
  admin = Integer(management[/\AManagement on 127\.0\.0\.1:(\d+)\s*\z/, 1])
  yield port, admin, child.pid
ensure
  if child
    Process.kill('TERM', child.pid) if child.alive?
    Timeout.timeout(9) { verify(child.value.success?, 'Host did not terminate cleanly') }
  end
end

def request(port, path = '/run', body = nil, **headers)
  Net::HTTP.start('127.0.0.1', port, nil, open_timeout: 2, read_timeout: 9) do |http|
    http.max_retries = 0
    res = http.send_request(body.nil? ? 'GET' : 'POST', path, body, headers.transform_keys(&:to_s))
    yield res if block_given?
    [res.code.to_i, res.body.to_s]
  end
end

def worker(port, queued: false)
  code, body = request(port, '/metrics')
  verify(code == 200, 'Metrics unavailable')
  data = body.lines.to_h { |line| name, value = line.split; [name, Integer(value)] }
  state = %w[processes stopping starts_total reaps_total].map { |name| data.fetch("wasssan_worker_#{name}") }
  queued ? state + [data.fetch('wasssan_waiting_requests')] : state
end

def worker_pids(pid)
  output, = Open3.capture2('pgrep', '-P', pid.to_s)
  output.split.map { |line| Integer(line) }
end

def slow_body_result(port)
  TCPSocket.open('127.0.0.1', port) do |socket|
    started = clock
    socket.write "POST /run HTTP/1.1\r\n"
    sleep 1.1
    socket.write "Host: 127.0.0.1\r\nContent-Length: 16\r\nConnection: close\r\n\r\n"
    sleep 0.4
    socket.write 'x'
    line = Timeout.timeout(4) { socket.gets }
    [Integer(line.split[1]), clock - started]
  end
end

def with_pending_body(port)
  TCPSocket.open('127.0.0.1', port) do |socket|
    socket.write "POST /run HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 1\r\n" \
                 "Expect: 100-continue\r\nConnection: close\r\n\r\n"
    Timeout.timeout(2) do
      verify(socket.gets&.split&.at(1) == '100' && socket.gets == "\r\n", 'Handler did not start reading the body')
    end
    yield socket
  end
end

run_host(COMPONENT) do |port, admin, pid|
  verify(request(admin, '/readyz') == [204, ''], 'Host not ready at zero')
  sockets = Array.new(32) { TCPSocket.open('127.0.0.1', port) }
  begin
    Timeout.timeout(1) { verify(request(admin, '/readyz') == [204, ''], 'Admission load starved readiness') }
  ensure
    sockets.each(&:close)
  end
  verify(request(port, '/no-route').first == 404, 'Unknown path accepted')
  verify(request(port, '/run', nil, Host: 'example.invalid').first == 421, 'Unknown host accepted')
  verify(request(port, '/run', 'a' * (1024 * 1024 + 1)).first == 413, 'Oversized request accepted')
  slow_status, slow_elapsed = slow_body_result(port)
  verify(slow_status == 408 && slow_elapsed >= 1.8 && slow_elapsed < 2.8, 'Receive deadline did not cover the whole request')
  with_pending_body(port) do |socket|
    Process.kill('STOP', pid)
    begin
      sleep 2.1
      socket.write 'x'
    ensure
      Process.kill('CONT', pid)
    end
    status = Timeout.timeout(2) { socket.gets }
    verify(status&.split&.at(1) == '408', 'Complete body accepted after the receive deadline')
  end
  verify(worker(admin) == [0, 0, 0, 0], 'Probe or rejected request started a guest')
  gate = Queue.new
  clients = Array.new(6) do |i|
    Thread.new do
      gate.pop
      request(port, '/run', "echo-#{i}")
    end
  end
  started = clock
  clients.each { gate << true }
  responses = clients.map(&:value)
  elapsed = (clock - started).round(3)
  unless responses == Array.new(6) { |i| [200, "echo-#{i}"] }
    raise "Concurrent responses differ after #{elapsed}s: statuses=#{responses.map(&:first)}, worker=#{worker(admin)} (live, stopping, starts, reaps)"
  end
  verify(worker(admin) == [1, 0, 1, 0] && worker_pids(pid).size == 1, 'Cold start was not shared')
  puts "Concurrent cold start: six responses, one child (#{elapsed}s)"

  body = '<p>echo</p>'
  echo = request(port, '/run', body) do |response|
    verify(response['Content-Type'] == 'application/octet-stream', 'Guest response is not binary')
    verify(response['X-Content-Type-Options'] == 'nosniff', 'Guest response can be sniffed')
  end
  verify(echo == [200, body], 'Binary echo changed the response')
  2.times { verify(request(port, '/run', 'count') == [200, '0'], 'Guest state leaked across requests') }
  verify(request(port, '/run', 'trap').first == 502, 'Guest trap was not isolated')
  verify(request(port, '/run', 'large').first == 502, 'Oversized guest response accepted')
  verify(request(port, '/run', 'reset-empty') == [205, ''], 'Empty Reset Content was rejected')
  verify(request(port, '/run', 'reset-nonempty') == [502, ''], 'Reset Content carried a body')
  TCPServer.open('127.0.0.1', 0) do |server|
    verify(request(port, '/run', "egress #{server.addr[1]}") == [200, 'denied'], 'Guest egress not denied')
    verify(server.accept_nonblock(exception: false) == :wait_readable, 'Guest reached the network')
  end
  puts 'Binary response, fresh store, trap, response limits and outgoing HTTP denial verified'

  sleep 25
  verify(worker(admin) == [1, 0, 1, 0], 'Child stopped before the idle TTL')
  verify(request(port) == [200, 'wasssan'], 'Arrival before idle deadline failed')
  refreshed = clock
  old, *others = worker_pids(pid)
  verify(old && others.empty?, 'Expected exactly one worker to suspend')
  Process.kill('STOP', old)
  begin
    sleep [0, refreshed + 29.6 - clock].max
    until_ready(3, step: 0.01) { worker(admin) == [1, 1, 1, 0] }
    arrival = Thread.new { request(port) }
    until_ready(0.2, step: 0.005) { worker(admin, queued: true) == [1, 1, 1, 0, 1] }
    verify(arrival.value == [200, 'wasssan'], 'Arrival during stop did not reach the next generation')
    verify(worker(admin) == [1, 0, 2, 1] && !worker_pids(pid).include?(old), 'Worker generations overlapped')
  ensure
    Process.kill('CONT', old) if worker_pids(pid).include?(old)
  end
  puts 'Idle race: request before deadline reused generation; request during reap started a new generation'

  idle_start = clock
  until_ready(33, step: 0.25) { worker(admin) == [0, 0, 2, 2] }
  verify(clock - idle_start >= 29, 'Idle stop occurred too soon')
  verify(worker_pids(pid).empty? && request(admin, '/readyz') == [204, ''], 'Host or worker did not scale as expected')
  verify(request(port) == [200, 'wasssan'] && worker(admin) == [1, 0, 3, 2], 'Request after zero did not restart')
  puts 'Idle: zero child processes after 30 seconds, host stays ready, next request starts again'

  old, *others = worker_pids(pid)
  verify(old && others.empty?, 'Expected exactly one worker before forcing an execution timeout')
  Process.kill('STOP', old)
  begin
    started = clock
    verify(request(port, '/run', 'must not replay') == [504, ''], 'Stalled execution did not return 504')
    verify((clock - started).between?(1.8, 3.0), 'Execution was not bounded by its two-second deadline')
    until_ready(2) { worker(admin) == [0, 0, 3, 3] }
    verify(worker_pids(pid).empty?, 'Timed-out worker was not reaped')
    verify(request(port, '/run', 'replacement') == [200, 'replacement'] && worker(admin) == [1, 0, 4, 3],
           'New request did not reach the replacement')
  ensure
    Process.kill('CONT', old) if worker_pids(pid).include?(old)
  end
  puts 'Execution timeout: 504, reap and replacement verified'
end

run_host(COMPONENT) do |port, admin, pid|
  with_pending_body(port) do |socket|
    Process.kill('TERM', pid)
    until_ready(1, step: 0.01) do
      TCPSocket.open('127.0.0.1', admin) { false }
    rescue Errno::ECONNREFUSED
      true
    end
    socket.write 'x'
    response = Timeout.timeout(2) { socket.read }
    head = response.split("\r\n\r\n", 2).first.to_s
    verify(head.lines.first&.split&.at(1) == '503' && head.match?(/^retry-after: 1\r?$/i),
           'Body completed after shutdown did not get 503 with Retry-After')
  end
  puts 'Shutdown: pending body refused with 503 and Retry-After'
end

Tempfile.create('wasssan-component') do |file|
  file.binmode
  file.write('not a component')
  file.flush
  run_host(file.path) do |port, admin, pid|
    verify(request(port).first == 503, 'Startup failure did not return 503')
    until_ready(2) { worker(admin) == [0, 0, 1, 1] }
    verify(request(port).first == 503 && worker(admin) == [0, 0, 1, 1], 'Cooldown started a second worker')
    File.binwrite(file.path, File.binread(COMPONENT))
    until_ready(3, step: 0.15) { request(port) == [200, 'wasssan'] }
    verify(worker(admin) == [1, 0, 2, 1] && worker_pids(pid).size == 1, 'Startup recovery failed')
    puts 'Startup failure: 503, reap, cooldown and successful retry verified'
  end
end
