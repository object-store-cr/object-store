require "http/client"
require "json"
require "openssl"
require "sync"
require "uri"
require "./store"
require "./range_read_io"

module ObjectStore
  # Hardened HTTP/HTTPS `ObjectStore` implementation (also aliased as
  # `ObjectStore::Http`) backed by per-origin pooled keep-alive `HTTP::Client`
  # connections.
  #
  # Key capabilities:
  # - Per-origin keep-alive connection pooling (`max_pool_size`), with
  #   automatic immediate retry when a reused socket was closed remotely
  # - Configurable connect, read, and write timeouts
  # - Exponential backoff with jitter retries on `408`/`429`/`5xx` responses
  #   (honoring `Retry-After`) and transient socket/TLS errors
  # - Automatic redirect following (`301`/`302`/`303`/`307`/`308`) with
  #   cross-origin stripping of `Authorization`, `Cookie`, and
  #   `Proxy-Authorization` headers
  # - Efficient partial reads via HTTP `Range` requests (`206 Partial Content`,
  #   transparently slicing `200 OK` responses and returning `Bytes.empty` on
  #   `416`) plus seekable `RangeReadIO` via `#open_read` / `#open_read_io`
  # - Conditional reads/writes (`If-Match`, `If-None-Match`)
  #
  # ```
  # headers = HTTP::Headers{"Authorization" => "Bearer my-token"}
  # store = ObjectStore::HttpObjectStore.new(
  #   base_url: "https://storage.example.com/datasets",
  #   default_headers: headers,
  #   max_retries: 4,
  #   connect_timeout: 5.seconds,
  #   read_timeout: 30.seconds,
  #   max_pool_size: 16,
  # )
  #
  # begin
  #   slice = store.get_range("2026/events.bin", offset: 0_i64, length: 1024_i64)
  # ensure
  #   store.close
  # end
  # ```
  class HttpObjectStore
    include ObjectStore

    # Default maximum number of retry attempts after an initial failure.
    DEFAULT_MAX_RETRIES = 3

    # Default initial exponential backoff delay in milliseconds.
    DEFAULT_BASE_BACKOFF_MS = 50

    # Default maximum backoff / `Retry-After` delay in milliseconds (5 s).
    DEFAULT_MAX_BACKOFF_MS = 5_000_i64

    # Default TCP connect timeout.
    DEFAULT_CONNECT_TIMEOUT = 10.seconds

    # Default socket read timeout.
    DEFAULT_READ_TIMEOUT = 30.seconds

    # Default socket write timeout.
    DEFAULT_WRITE_TIMEOUT = 30.seconds

    # Default maximum number of HTTP redirects followed per request.
    DEFAULT_MAX_REDIRECTS = 5

    # Default maximum number of idle keep-alive connections cached per origin.
    DEFAULT_MAX_POOL_SIZE = 16

    # HTTP status codes that trigger automatic retries with backoff.
    RETRIABLE_STATUS_CODES = {408, 429, 500, 502, 503, 504}

    # HTTP redirect status codes followed automatically.
    REDIRECT_STATUS_CODES = {301, 302, 303, 307, 308}

    # :nodoc:
    private struct OriginKey
      getter scheme : String
      getter host : String
      getter port : Int32

      def initialize(@scheme : String, @host : String, @port : Int32)
      end

      def_equals_and_hash @scheme, @host, @port
    end

    # Base HTTP/HTTPS URL prefixed to relative object paths.
    getter base_url : String

    # Default HTTP headers attached to every request (e.g., `Authorization`).
    getter default_headers : HTTP::Headers

    # Maximum retry attempts on retryable status codes and transient I/O errors.
    getter max_retries : Int32

    # Base backoff delay in milliseconds for exponential retry backoff.
    getter base_backoff_ms : Int32

    # Maximum backoff delay in milliseconds (also caps `Retry-After`).
    getter max_backoff_ms : Int64

    # TCP connect timeout per connection.
    getter connect_timeout : Time::Span

    # Socket read timeout per connection.
    getter read_timeout : Time::Span

    # Socket write timeout per connection.
    getter write_timeout : Time::Span

    # Maximum number of redirects followed per request.
    getter max_redirects : Int32

    # Maximum idle keep-alive connections retained per `(scheme, host, port)` origin.
    getter max_pool_size : Int32

    @pool_mutex = Sync::Mutex.new
    @pool = Hash(OriginKey, Array(HTTP::Client)).new
    @closed = Atomic(Bool).new(false)

    # Creates an `HttpObjectStore` rooted at *base_url*.
    #
    # Relative object paths are percent-encoded per path segment and joined
    # onto *base_url*; full `http://` or `https://` URLs passed as *path* are
    # requested directly.
    #
    # Raises `ArgumentError` if *max_retries*, *base_backoff_ms*,
    # *max_redirects*, or *max_pool_size* is negative.
    def initialize(
      @base_url : String,
      @default_headers : HTTP::Headers = HTTP::Headers.new,
      @max_retries : Int32 = DEFAULT_MAX_RETRIES,
      @base_backoff_ms : Int32 = DEFAULT_BASE_BACKOFF_MS,
      @max_backoff_ms : Int64 = DEFAULT_MAX_BACKOFF_MS,
      @connect_timeout : Time::Span = DEFAULT_CONNECT_TIMEOUT,
      @read_timeout : Time::Span = DEFAULT_READ_TIMEOUT,
      @write_timeout : Time::Span = DEFAULT_WRITE_TIMEOUT,
      @max_redirects : Int32 = DEFAULT_MAX_REDIRECTS,
      @max_pool_size : Int32 = DEFAULT_MAX_POOL_SIZE,
    )
      raise ArgumentError.new("max_retries must be non-negative, got #{@max_retries}") if @max_retries < 0
      raise ArgumentError.new("base_backoff_ms must be non-negative, got #{@base_backoff_ms}") if @base_backoff_ms < 0
      raise ArgumentError.new("max_redirects must be non-negative, got #{@max_redirects}") if @max_redirects < 0
      raise ArgumentError.new("max_pool_size must be non-negative, got #{@max_pool_size}") if @max_pool_size < 0
    end

    # Closes all pooled keep-alive `HTTP::Client` connections and prevents
    # further connection reuse.
    def close : Nil
      return if @closed.swap(true)
      clients = [] of HTTP::Client
      @pool_mutex.synchronize do
        @pool.each_value { |arr| clients.concat(arr) }
        @pool.clear
      end
      clients.each { |c| c.close rescue nil }
    end

    # Returns `true` if `#close` has been called.
    def closed? : Bool
      @closed.get
    end

    # Returns the total number of idle connections currently cached across all
    # origins in the pool.
    def pooled_connections : Int32
      @pool_mutex.synchronize do
        total = 0
        @pool.each_value { |arr| total += arr.size }
        total
      end
    end

    # Fetches the full object body via HTTP `GET`.
    #
    # Raises `NotFoundError` on `404` or `Error` on other non-2xx status codes.
    def get(path : String) : Bytes
      url = build_url(path)
      status, _headers, body = execute_request("GET", url, @default_headers)
      if status == 404
        raise NotFoundError.new("HttpObjectStore GET #{url} failed (404): #{String.new(body)}")
      end
      unless (200..299).includes?(status)
        raise Error.new("HttpObjectStore GET #{url} failed (#{status}): #{String.new(body)}")
      end
      body
    end

    # Fetches the object body via HTTP `GET`, returning `nil` on `404`.
    def get_if_exists(path : String) : Bytes?
      url = build_url(path)
      status, _headers, body = execute_request("GET", url, @default_headers)
      return nil if status == 404
      return body if (200..299).includes?(status)
      raise Error.new("HttpObjectStore GET #{url} failed (#{status}): #{String.new(body)}")
    end

    # Performs a conditional HTTP `GET` sending `If-Match` and/or
    # `If-None-Match` headers.
    #
    # Maps `304` to `NotModifiedError`, `412` to `PreconditionFailedError`, and
    # `404` to `NotFoundError`.
    def get_opts(path : String, options : GetOptions) : Bytes
      url = build_url(path)
      headers = build_headers
      if im = options.if_match
        headers["If-Match"] = im
      end
      if inm = options.if_none_match
        headers["If-None-Match"] = inm
      end
      status, _resp_headers, body = execute_request("GET", url, headers)
      case status
      when 200..299
        body
      when 304
        raise NotModifiedError.new("HttpObjectStore GET #{url} not modified (304)")
      when 412
        raise PreconditionFailedError.new("HttpObjectStore GET #{url} precondition failed (412): #{String.new(body)}")
      when 404
        raise NotFoundError.new("HttpObjectStore GET #{url} failed (404): #{String.new(body)}")
      else
        raise Error.new("HttpObjectStore GET #{url} failed (#{status}): #{String.new(body)}")
      end
    end

    # Reads up to *length* bytes starting at *offset* using an HTTP
    # `Range: bytes=start-end` header.
    #
    # Handles `206 Partial Content`, falls back to slicing `200 OK` if the
    # server ignores `Range`, returns `Bytes.empty` on `416`, and raises
    # `NotFoundError` on `404`.
    def get_range(path : String, offset : Int64, length : Int64) : Bytes
      if length <= 0_i64
        # Verify object exists consistently with MemoryObjectStore & LocalObjectStore
        head_size(path)
        return Bytes.empty
      end

      start = offset < 0_i64 ? 0_i64 : offset
      end_byte = (length - 1_i64 > Int64::MAX - start) ? Int64::MAX : (start + length - 1_i64)

      url = build_url(path)
      headers = build_headers
      headers["Range"] = "bytes=#{start}-#{end_byte}"

      status, _resp_headers, body = execute_request("GET", url, headers)
      case status
      when 206
        body
      when 200
        return Bytes.empty if start >= body.size.to_i64
        actual_len = Math.min(Math.min(length, body.size.to_i64 - start), Int32::MAX.to_i64).to_i32
        result = Bytes.new(actual_len)
        body[start.to_i32, actual_len].copy_to(result)
        result
      when 416
        Bytes.empty
      when 404
        raise NotFoundError.new("HttpObjectStore range GET #{url} failed (404): #{String.new(body)}")
      else
        raise Error.new("HttpObjectStore range GET #{url} failed (#{status}): #{String.new(body)}")
      end
    end

    # Queries object metadata via HTTP `HEAD`, parsing `Content-Length`,
    # `Last-Modified`, `ETag`, and `x-amz-version-id` / `X-Object-Version`.
    #
    # Falls back to `#get` to compute size if the server omits `Content-Length`.
    def head(path : String) : ObjectMeta
      url = build_url(path)
      status, headers, _body = execute_request("HEAD", url, @default_headers)
      if status == 404
        raise NotFoundError.new("HttpObjectStore HEAD #{url} failed (404)")
      end
      unless (200..299).includes?(status)
        raise Error.new("HttpObjectStore HEAD #{url} failed (#{status})")
      end
      size = if (cl = headers["Content-Length"]?) && (parsed = cl.strip.to_i64?) && parsed >= 0_i64
               parsed
             else
               get(path).size.to_i64
             end
      last_mod = headers["Last-Modified"]?.try { |lm| HTTP.parse_time(lm) }
      etag = headers["ETag"]?
      version = headers["x-amz-version-id"]? || headers["X-Object-Version"]?
      ObjectMeta.new(
        path: path,
        size: size,
        last_modified: last_mod,
        e_tag: etag,
        version: version,
      )
    end

    # Returns the object's byte length via `#head`.
    def head_size(path : String) : Int64
      head(path).size
    end

    # Returns a seekable `RangeReadIO` backed by HTTP `Range` requests.
    def open_read_io(path : String) : IO
      RangeReadIO.new(self, path)
    end

    # Uploads *data* to *path* via HTTP `PUT`.
    def put(path : String, data : Bytes) : Nil
      url = build_url(path)
      headers = build_headers
      headers["Content-Length"] = data.size.to_s
      status, _resp_headers, body = execute_request("PUT", url, headers, body: data)
      unless (200..299).includes?(status)
        raise Error.new("HttpObjectStore PUT #{url} failed (#{status}): #{String.new(body)}")
      end
    end

    # Performs an atomic create-if-absent HTTP `PUT` with `If-None-Match: *`.
    #
    # Returns `true` on `2xx`, `false` on `412` / `409`, and raises `Error` on
    # unexpected status codes.
    def put_if_absent(path : String, data : Bytes) : Bool
      url = build_url(path)
      headers = build_headers
      headers["Content-Length"] = data.size.to_s
      headers["If-None-Match"] = "*"
      status, _resp_headers, body = execute_request("PUT", url, headers, body: data)
      return true if (200..299).includes?(status)
      return false if status == 412 || status == 409
      raise Error.new("HttpObjectStore conditional PUT #{url} failed (#{status}): #{String.new(body)}")
    end

    # Performs a conditional HTTP `PUT` according to *mode* (`If-None-Match: *`
    # for `PutMode::Create`, `If-Match` for `PutMode.update`) and returns
    # `ObjectMeta`.
    #
    # Raises `PreconditionFailedError` on `412`, `409`, or `404` during update.
    def put_opts(path : String, data : Bytes, mode : PutMode = PutMode::Overwrite) : ObjectMeta
      url = build_url(path)
      headers = build_headers
      headers["Content-Length"] = data.size.to_s
      case mode.kind
      when .overwrite?
        # Unconditional PUT
      when .create?
        headers["If-None-Match"] = "*"
      when .update?
        headers["If-Match"] = mode.e_tag.not_nil!
      end

      status, resp_headers, body = execute_request("PUT", url, headers, body: data)
      if status == 412 || status == 409 || (mode.update? && status == 404)
        raise PreconditionFailedError.new("HttpObjectStore conditional PUT #{url} failed (#{status}): #{String.new(body)}")
      end
      unless (200..299).includes?(status)
        raise Error.new("HttpObjectStore PUT #{url} failed (#{status}): #{String.new(body)}")
      end

      if etag = resp_headers["ETag"]?
        last_mod = resp_headers["Last-Modified"]?.try { |lm| HTTP.parse_time(lm) }
        version = resp_headers["x-amz-version-id"]? || resp_headers["X-Object-Version"]?
        ObjectMeta.new(path: path, size: data.size.to_i64, last_modified: last_mod, e_tag: etag, version: version)
      else
        head(path)
      end
    end

    # Checks whether *path* exists via HTTP `HEAD` (`2xx` => `true`, `404` => `false`).
    def exists?(path : String) : Bool
      url = build_url(path)
      status, _headers, _body = execute_request("HEAD", url, @default_headers)
      return true if (200..299).includes?(status)
      return false if status == 404
      raise Error.new("HttpObjectStore HEAD #{url} failed (#{status})")
    end

    # Deletes *path* via HTTP `DELETE`, treating `2xx` and `404` as success.
    def delete(path : String) : Nil
      url = build_url(path)
      status, _headers, body = execute_request("DELETE", url, @default_headers)
      return if (200..299).includes?(status) || status == 404
      raise Error.new("HttpObjectStore DELETE #{url} failed (#{status}): #{String.new(body)}")
    end

    # Lists keys under `#base_url` matching *prefix* via `GET /?prefix=...`.
    #
    # Parses `application/json` responses (either a JSON array of strings or an
    # object with a `"keys"` string array) as well as `text/plain`
    # newline-delimited key listings. Returns `[] of String` on `404`.
    def list(prefix : String = "") : Array(String)
      url = prefix.empty? ? build_url("") : "#{build_url("")}?prefix=#{URI.encode_www_form(prefix)}"
      status, headers, raw_body = execute_request("GET", url, @default_headers)
      return [] of String if status == 404
      unless (200..299).includes?(status)
        raise Error.new("HttpObjectStore GET #{url} failed (#{status}): #{String.new(raw_body)}")
      end

      body_str = String.new(raw_body)
      content_type = headers["Content-Type"]? || ""
      keys = [] of String
      if content_type.includes?("application/json")
        parsed = JSON.parse(body_str)
        if arr = parsed.as_a?
          arr.each { |item| item.as_s?.try { |s| keys << s } }
        elsif obj = parsed.as_h?
          if arr2 = obj["keys"]?.try(&.as_a?)
            arr2.each { |item| item.as_s?.try { |s| keys << s } }
          end
        end
      elsif content_type.includes?("text/plain")
        body_str.each_line do |line|
          trimmed = line.strip
          keys << trimmed unless trimmed.empty?
        end
      end

      if prefix.empty?
        keys.sort!
      else
        keys.select(&.starts_with?(prefix)).sort!
      end
    rescue ex : JSON::ParseException
      raise Error.new("HttpObjectStore GET #{url} returned invalid JSON: #{ex.message}", cause: ex)
    end

    # Executes an HTTP request with keep-alive connection pooling, automatic
    # 301/302/303/307/308 redirect following, and exponential backoff + jitter
    # retries on 408/429/5xx and transient network errors.
    private def execute_request(
      method : String,
      url : String,
      headers : HTTP::Headers,
      body : Bytes? = nil,
    ) : {Int32, HTTP::Headers, Bytes}
      attempt = 0
      loop do
        begin
          status, resp_headers, resp_body = execute_with_redirects(method, url, headers, body)
          if RETRIABLE_STATUS_CODES.includes?(status) && attempt < @max_retries
            sleep compute_backoff(attempt, resp_headers["Retry-After"]?)
            attempt += 1
            next
          end
          return {status, resp_headers, resp_body}
        rescue ex : IO::Error | Socket::Error | OpenSSL::SSL::Error
          if attempt < @max_retries
            sleep compute_backoff(attempt, nil)
            attempt += 1
            next
          end
          raise Error.new("HttpObjectStore #{method} #{url} failed after #{attempt + 1} attempts: #{ex.message}", cause: ex)
        end
      end
    end

    private def execute_with_redirects(
      method : String,
      url : String,
      headers : HTTP::Headers,
      body : Bytes?,
    ) : {Int32, HTTP::Headers, Bytes}
      current_method = method
      current_url = url
      current_headers = headers
      current_body = body
      redirects = 0

      loop do
        uri = URI.parse(current_url)
        status, resp_headers, resp_body = perform_single_request(current_method, uri, current_headers, current_body)

        if REDIRECT_STATUS_CODES.includes?(status)
          location = resp_headers["Location"]?
          unless location && !location.empty?
            raise Error.new("HttpObjectStore #{current_method} #{current_url} returned redirect #{status} without Location header")
          end
          if redirects >= @max_redirects
            raise Error.new("HttpObjectStore #{method} #{url} exceeded max redirects (#{@max_redirects})")
          end

          next_uri = uri.resolve(location)
          same_origin = (next_uri.scheme || "http").downcase == (uri.scheme || "http").downcase &&
                        (next_uri.host || "").downcase == (uri.host || "").downcase &&
                        effective_port(next_uri) == effective_port(uri)
          unless same_origin
            current_headers = current_headers.dup
            current_headers.delete("Authorization")
            current_headers.delete("Cookie")
            current_headers.delete("Proxy-Authorization")
          end
          if status == 303 && current_method != "GET" && current_method != "HEAD"
            current_method = "GET"
            current_body = nil
            current_headers = current_headers.dup
            current_headers.delete("Content-Length")
          end
          current_url = next_uri.to_s
          redirects += 1
          next
        end

        return {status, resp_headers, resp_body}
      end
    end

    private def perform_single_request(
      method : String,
      uri : URI,
      headers : HTTP::Headers,
      body : Bytes?,
    ) : {Int32, HTTP::Headers, Bytes}
      key = origin_key(uri)
      req_path = uri.request_target
      req_headers = headers.dup
      req_headers["Connection"] = "keep-alive" unless req_headers.has_key?("Connection")

      client, reused = checkout_client(key)
      keep = false
      begin
        status = 0
        resp_headers = HTTP::Headers.new
        resp_body = Bytes.empty

        req_body : IO? = body ? IO::Memory.new(body, writable: false) : nil
        client.exec(method, req_path, headers: req_headers, body: req_body) do |resp|
          status = resp.status_code
          resp_headers = resp.headers
          if method != "HEAD" && (bio = resp.body_io?)
            resp_body = bio.getb_to_end
          end
          keep = resp.keep_alive?
        end

        return {status, resp_headers, resp_body}
      rescue ex : IO::Error | Socket::Error | OpenSSL::SSL::Error
        keep = false
        client.close rescue nil
        # If a pooled keep-alive socket was closed remotely before our request,
        # retry once immediately on a fresh connection before counting against retries.
        if reused
          return perform_fresh_request(method, uri, req_path, req_headers, body)
        end
        raise ex
      ensure
        if keep && !@closed.get
          checkin_client(key, client)
        else
          client.close rescue nil
        end
      end
    end

    private def perform_fresh_request(
      method : String,
      uri : URI,
      req_path : String,
      req_headers : HTTP::Headers,
      body : Bytes?,
    ) : {Int32, HTTP::Headers, Bytes}
      key = origin_key(uri)
      client = build_client(key)
      keep = false
      begin
        status = 0
        resp_headers = HTTP::Headers.new
        resp_body = Bytes.empty

        req_body : IO? = body ? IO::Memory.new(body, writable: false) : nil
        client.exec(method, req_path, headers: req_headers, body: req_body) do |resp|
          status = resp.status_code
          resp_headers = resp.headers
          if method != "HEAD" && (bio = resp.body_io?)
            resp_body = bio.getb_to_end
          end
          keep = resp.keep_alive?
        end

        {status, resp_headers, resp_body}
      ensure
        if keep && !@closed.get
          checkin_client(key, client)
        else
          client.close rescue nil
        end
      end
    end

    private def checkout_client(key : OriginKey) : {HTTP::Client, Bool}
      if @max_pool_size > 0 && !@closed.get
        pooled = @pool_mutex.synchronize do
          arr = @pool[key]?
          arr && !arr.empty? ? arr.pop : nil
        end
        return {pooled, true} if pooled
      end
      {build_client(key), false}
    end

    private def checkin_client(key : OriginKey, client : HTTP::Client) : Nil
      if @max_pool_size <= 0 || @closed.get
        client.close rescue nil
        return
      end
      stored = @pool_mutex.synchronize do
        next false if @closed.get
        arr = @pool[key] ||= [] of HTTP::Client
        if arr.size < @max_pool_size
          arr << client
          true
        else
          false
        end
      end
      client.close rescue nil unless stored
    end

    private def build_client(key : OriginKey) : HTTP::Client
      tls = key.scheme == "https"
      client = HTTP::Client.new(key.host, port: key.port, tls: tls)
      client.connect_timeout = @connect_timeout
      client.read_timeout = @read_timeout
      client.write_timeout = @write_timeout
      client
    end

    private def origin_key(uri : URI) : OriginKey
      scheme = (uri.scheme || "http").downcase
      host = (uri.host || raise ArgumentError.new("Missing host in URL: #{uri}")).downcase
      port = effective_port(uri)
      OriginKey.new(scheme, host, port)
    end

    private def effective_port(uri : URI) : Int32
      if p = uri.port
        p
      else
        (uri.scheme || "http").downcase == "https" ? 443 : 80
      end
    end

    private def compute_backoff(attempt : Int32, retry_after : String?) : Time::Span
      return Time::Span::ZERO if @max_backoff_ms <= 0_i64
      parsed_ra = HttpTransport.parse_retry_after(retry_after, @max_backoff_ms)
      return parsed_ra if parsed_ra
      return Time::Span::ZERO if @base_backoff_ms <= 0
      HttpTransport.compute_backoff(attempt, @base_backoff_ms.to_i64, @max_backoff_ms)
    end

    private def build_url(path : String) : String
      return path if path.starts_with?("http://") || path.starts_with?("https://")
      base = @base_url.rstrip('/')
      clean = path.lstrip('/')
      return "#{base}/" if clean.empty?
      encoded = clean.split('/').map { |seg| URI.encode_path_segment(seg) }.join('/')
      "#{base}/#{encoded}"
    end

    private def build_headers : HTTP::Headers
      @default_headers.dup
    end
  end

  # Short alias for `HttpObjectStore`.
  alias Http = HttpObjectStore
end
