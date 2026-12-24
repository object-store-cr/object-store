require "atomic"
require "http/client"
require "http/headers"
require "openssl"
require "sync"

module ObjectStore
  # Thread-safe pool of reusable `HTTP::Client` connections for a single origin
  # (`host`, `port`, `tls`).
  #
  # Reuses HTTP/1.1 keep-alive connections across fibers and execution contexts,
  # bounds simultaneous in-flight connections via a counting semaphore
  # (`max_active_connections`), enforces connect/read/write timeouts and idle
  # connection TTL (`idle_timeout`), and discards connections on error, EOF, or
  # `Connection: close`.
  #
  # Used by companion cloud drivers (`object-store-s3`, `object-store-gcs`,
  # `object-store-azure`) and available for custom HTTP-based `ObjectStore`
  # implementations.
  #
  # ```
  # pool = ObjectStore::HttpConnectionPool.new(
  #   host: "example.com",
  #   port: 443,
  #   tls: true,
  #   max_pool_size: 16,
  #   max_active_connections: 32,
  #   idle_timeout: 30.seconds,
  # )
  #
  # begin
  #   req = HTTP::Request.new("GET", "/data/sample.bin")
  #   body = ObjectStore::HttpTransport.exec_pooled(pool, req) do |resp|
  #     ObjectStore::HttpTransport.read_body_bytes(resp)
  #   end
  # ensure
  #   pool.close
  # end
  # ```
  class HttpConnectionPool
    # Default maximum number of idle keep-alive connections retained in the pool.
    DEFAULT_MAX_POOL_SIZE = 32

    # Default maximum number of simultaneous in-flight connections allowed.
    DEFAULT_MAX_ACTIVE_CONNECTIONS = 64

    # Default maximum time an idle connection may sit in the pool before being closed.
    DEFAULT_IDLE_TIMEOUT = 60.seconds

    # :nodoc:
    private struct IdleEntry
      getter client : HTTP::Client
      getter idle_since : Time::Instant

      def initialize(@client : HTTP::Client, @idle_since : Time::Instant)
      end
    end

    # Target origin hostname.
    getter host : String

    # Target origin port (`nil` uses the protocol default: `443` for TLS, `80` otherwise).
    getter port : Int32?

    # TCP connect timeout applied to created `HTTP::Client` instances.
    getter connect_timeout : Time::Span

    # Socket read timeout applied to created `HTTP::Client` instances.
    getter read_timeout : Time::Span

    # Socket write timeout applied to created `HTTP::Client` instances.
    getter write_timeout : Time::Span

    # Maximum number of idle connections kept in the pool (`0` disables idle pooling).
    getter max_pool_size : Int32

    # Maximum number of concurrently checked-out connections across all fibers.
    getter max_active_connections : Int32

    # Maximum idle duration before a pooled connection is discarded upon checkout.
    getter idle_timeout : Time::Span

    @tls : Bool | OpenSSL::SSL::Context::Client
    @mutex = Sync::Mutex.new
    @idle = Array(IdleEntry).new
    @permits : Channel(Nil)
    @active_count = Atomic(Int64).new(0_i64)
    @created_count = Atomic(Int64).new(0_i64)
    @closed = false

    # Creates a connection pool targeting *host* (and optional *port* / *tls*).
    #
    # Raises `ArgumentError` if *max_pool_size* is negative or
    # *max_active_connections* is not positive.
    def initialize(
      @host : String,
      @port : Int32? = nil,
      @tls : Bool | OpenSSL::SSL::Context::Client = false,
      @connect_timeout : Time::Span = 10.seconds,
      @read_timeout : Time::Span = 60.seconds,
      @write_timeout : Time::Span = 60.seconds,
      @max_pool_size : Int32 = DEFAULT_MAX_POOL_SIZE,
      @max_active_connections : Int32 = DEFAULT_MAX_ACTIVE_CONNECTIONS,
      @idle_timeout : Time::Span = DEFAULT_IDLE_TIMEOUT,
    )
      raise ArgumentError.new("max_pool_size must be non-negative") if @max_pool_size < 0
      raise ArgumentError.new("max_active_connections must be positive") if @max_active_connections <= 0
      @permits = Channel(Nil).new(@max_active_connections)
      @max_active_connections.times { @permits.send(nil) }
    end

    # Total number of new `HTTP::Client` instances created by this pool.
    def created_count : Int64
      @created_count.get
    end

    # Current number of idle connections sitting in the pool.
    def idle_size : Int32
      @mutex.synchronize { @idle.size }
    end

    # Current number of checked-out (in-flight) connections.
    def active_connections : Int32
      @active_count.get.to_i32
    end

    # Returns `true` if `#close` has been called on this pool.
    def closed? : Bool
      @mutex.synchronize { @closed }
    end

    # Acquires an active-connection permit and returns either a non-expired idle
    # `HTTP::Client` or a newly constructed one.
    #
    # Callers MUST pair every `#checkout` with either `#checkin` or `#discard`
    # (prefer `HttpTransport.exec_pooled` to handle this automatically).
    # Raises `IO::Error` if the pool is closed.
    def checkout : HTTP::Client
      @permits.receive
      @active_count.add(1_i64)
      stale : Array(HTTP::Client)? = nil
      begin
        now = Time.instant
        client = @mutex.synchronize do
          raise IO::Error.new("HttpConnectionPool is closed") if @closed
          found : HTTP::Client? = nil
          while entry = @idle.pop?
            if @idle_timeout > Time::Span.zero && (now - entry.idle_since) > @idle_timeout
              (stale ||= Array(HTTP::Client).new) << entry.client
            else
              found = entry.client
              break
            end
          end
          @created_count.add(1_i64) unless found
          found
        end
        stale.try(&.each { |c| close_client(c) })
        client || build_client
      rescue ex
        stale.try(&.each { |c| close_client(c) })
        @active_count.sub(1_i64)
        @permits.send(nil)
        raise ex
      end
    end

    # Returns a healthy keep-alive *client* to the idle pool (or closes it if
    # the pool is closed or already at `#max_pool_size`) and releases its active
    # connection permit.
    def checkin(client : HTTP::Client) : Nil
      should_close = false
      begin
        now = Time.instant
        @mutex.synchronize do
          if @closed || @idle.size >= @max_pool_size
            should_close = true
          else
            @idle << IdleEntry.new(client, now)
          end
        end
        close_client(client) if should_close
      ensure
        @active_count.sub(1_i64)
        @permits.send(nil)
      end
    end

    # Closes *client* without returning it to the idle pool and releases its
    # active connection permit.
    def discard(client : HTTP::Client) : Nil
      begin
        close_client(client)
      ensure
        @active_count.sub(1_i64)
        @permits.send(nil)
      end
    end

    # Marks the pool closed and closes all currently idle connections.
    def close : Nil
      entries = @mutex.synchronize do
        @closed = true
        drained = @idle.dup
        @idle.clear
        drained
      end
      entries.each { |entry| close_client(entry.client) }
    end

    private def build_client : HTTP::Client
      client = HTTP::Client.new(@host, port: @port, tls: @tls)
      client.connect_timeout = @connect_timeout
      client.read_timeout = @read_timeout
      client.write_timeout = @write_timeout
      client
    end

    private def close_client(client : HTTP::Client) : Nil
      client.close
    rescue
      # Ignore close errors on already-closed sockets
    end
  end

  # Shared HTTP transport helpers used by `HttpObjectStore` and cloud drivers
  # (`object-store-s3`, `object-store-gcs`, `object-store-azure`).
  #
  # Provides pooled request execution, retryable status classification, RFC 7231
  # `Retry-After` parsing, jittered exponential backoff, exact-allocation body
  # readers, and safe keep-alive body draining.
  module HttpTransport
    # Default initial exponential backoff delay in milliseconds (100 ms).
    DEFAULT_BASE_BACKOFF_MS = 100_i64

    # Default upper bound for backoff and `Retry-After` delays in milliseconds (30 s).
    DEFAULT_MAX_BACKOFF_MS = 30_000_i64

    # Default maximum unread response bytes drained to keep a connection reusable (64 KiB).
    DEFAULT_DRAIN_MAX_BYTES = 65_536

    # Executes *request* using a pooled `HTTP::Client`, yielding the streaming
    # `HTTP::Client::Response`.
    #
    # Preserves keep-alive connections when the block completes normally or
    # raises an `ObjectStore::Error` (after draining any unread response body).
    # Discards the connection on `5xx` responses, transport exceptions, or
    # `Connection: close`.
    #
    # ```
    # req = HTTP::Request.new("GET", "/health")
    # status = ObjectStore::HttpTransport.exec_pooled(pool, req) do |resp|
    #   resp.status_code
    # end
    # ```
    def self.exec_pooled(
      pool : HttpConnectionPool,
      request : HTTP::Request,
      & : HTTP::Client::Response -> T
    ) : T forall T
      client = pool.checkout
      reusable = false
      user_error : Exception? = nil
      result_box : T? = nil
      has_result = false
      begin
        client.exec(request) do |resp|
          begin
            result_box = yield resp
            has_result = true
            reusable = resp.status_code < 500 && resp.keep_alive? && drain_body_quietly(resp)
          rescue ex : ObjectStore::Error
            reusable = resp.status_code < 500 && resp.keep_alive? && drain_body_quietly(resp)
            user_error = ex
          rescue ex
            reusable = false
            user_error = ex
          end
        end
      ensure
        if reusable
          pool.checkin(client)
        else
          pool.discard(client)
        end
      end
      if err = user_error
        raise err
      end
      if has_result
        result_box.as(T)
      else
        raise Error.new("HttpTransport.exec_pooled completed without yielding a response")
      end
    end

    # Returns `true` for transient HTTP status codes eligible for retry
    # (`408`, `429`, and `500..599`).
    def self.retryable_status?(code : Int32) : Bool
      code == 408 || code == 429 || (code >= 500 && code < 600)
    end

    # Parses an RFC 7231 `Retry-After` header (integer delta-seconds or
    # HTTP-date), clamping the resulting delay to *max_backoff_ms*.
    #
    # Returns `nil` if *header* is `nil`, empty, or unparseable.
    def self.parse_retry_after(
      header : String?,
      max_backoff_ms : Int64 = DEFAULT_MAX_BACKOFF_MS,
    ) : Time::Span?
      return nil unless header
      trimmed = header.strip
      return nil if trimmed.empty?

      max_span = max_backoff_ms.milliseconds
      if secs = trimmed.to_i64?
        return Time::Span.zero if secs <= 0_i64
        max_secs = max_backoff_ms // 1000_i64
        return max_span if secs >= max_secs
        return secs.seconds
      end

      begin
        target = HTTP.parse_time(trimmed)
        if target
          delta = target - Time.utc
          return Time::Span.zero if delta <= Time::Span.zero
          return delta > max_span ? max_span : delta
        end
      rescue
        nil
      end
      nil
    end

    # Computes an exponential backoff delay with 50%–100% jitter for retry
    # *attempt* (`0`-indexed), honoring a capped *retry_after* when provided.
    def self.compute_backoff(
      attempt : Int32,
      base_backoff_ms : Int64 = DEFAULT_BASE_BACKOFF_MS,
      max_backoff_ms : Int64 = DEFAULT_MAX_BACKOFF_MS,
      retry_after : Time::Span? = nil,
    ) : Time::Span
      max_span = max_backoff_ms.milliseconds
      if retry_after
        clamped = retry_after > max_span ? max_span : retry_after
        return clamped > Time::Span.zero ? clamped : Time::Span.zero
      end

      shift = attempt < 0 ? 0 : (attempt > 30 ? 30 : attempt)
      base = base_backoff_ms > 0_i64 ? base_backoff_ms : 1_i64
      exp_ms = if shift > 0 && base > (max_backoff_ms >> shift)
                 max_backoff_ms
               else
                 Math.min(max_backoff_ms, base << shift)
               end
      half = Math.max(1_i64, exp_ms // 2_i64)
      jitter = half + Random.rand(Math.max(1_i64, exp_ms - half + 1_i64))
      jitter.milliseconds
    end

    # Sleeps for the duration returned by `.compute_backoff`.
    def self.sleep_backoff(
      attempt : Int32,
      base_backoff_ms : Int64 = DEFAULT_BASE_BACKOFF_MS,
      max_backoff_ms : Int64 = DEFAULT_MAX_BACKOFF_MS,
      retry_after : Time::Span? = nil,
    ) : Nil
      delay = compute_backoff(attempt, base_backoff_ms, max_backoff_ms, retry_after)
      sleep(delay) if delay > Time::Span.zero
    end

    # Reads the full response body into a writable `Bytes`, pre-allocating the
    # exact buffer size when `Content-Length` is known and `Transfer-Encoding`
    # is absent.
    def self.read_body_bytes(resp : HTTP::Client::Response) : Bytes
      io = resp.body_io?
      return Bytes.empty unless io
      if !resp.headers.has_key?("Transfer-Encoding")
        if cl_hdr = resp.headers["Content-Length"]?
          if cl = cl_hdr.to_i64?
            return Bytes.empty if cl == 0_i64
            if cl > 0_i64 && cl <= Int32::MAX
              buf = Bytes.new(cl.to_i32)
              io.read_fully(buf)
              return buf
            end
          end
        end
      end
      io.getb_to_end
    end

    # Reads the full response body into a `String`, pre-allocating the exact
    # buffer size when `Content-Length` is known and `Transfer-Encoding` is
    # absent.
    def self.read_body_string(resp : HTTP::Client::Response) : String
      io = resp.body_io?
      return "" unless io
      if !resp.headers.has_key?("Transfer-Encoding")
        if cl_hdr = resp.headers["Content-Length"]?
          if cl = cl_hdr.to_i64?
            return "" if cl == 0_i64
            if cl > 0_i64 && cl <= Int32::MAX
              size = cl.to_i32
              return String.new(size) do |ptr|
                io.read_fully(Slice.new(ptr, size))
                {size, 0}
              end
            end
          end
        end
      end
      io.gets_to_end
    end

    # Drains up to *max_bytes* from any unread response body so the underlying
    # keep-alive connection can be safely returned to the pool.
    #
    # Returns `true` if the body reached EOF within the limit, or `false` if
    # the connection should be discarded.
    def self.drain_body_quietly(
      resp : HTTP::Client::Response,
      max_bytes : Int32 = DEFAULT_DRAIN_MAX_BYTES,
    ) : Bool
      io = resp.body_io?
      return true unless io
      buf = uninitialized UInt8[4096]
      drained = 0
      loop do
        n = io.read(buf.to_slice)
        return true if n == 0
        drained += n
        return false if drained > max_bytes
      end
    rescue
      false
    end
  end
end
