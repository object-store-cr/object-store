require "http/client"
require "json"
require "uri"
require "./object_store"
require "./range_read_io"

module Querious
  module IOStore
    # HTTP/HTTPS `ObjectStore` implementation backed by Crystal's `HTTP::Client`.
    # Supports efficient partial reads via HTTP `Range` requests (`206 Partial Content`
    # with automatic fallback for `200 OK`) and `HEAD` size inspection.
    class HttpObjectStore
      include ObjectStore

      getter base_url : String
      getter default_headers : HTTP::Headers

      def initialize(
        @base_url : String,
        @default_headers : HTTP::Headers = HTTP::Headers.new,
      )
      end

      def get(path : String) : Bytes
        url = build_url(path)
        HTTP::Client.get(url, headers: build_headers) do |resp|
          unless resp.success?
            body = resp.body_io.gets_to_end
            if resp.status_code == 404
              raise NotFoundError.new("HttpObjectStore GET #{url} failed (404): #{body}")
            end
            raise Error.new("HttpObjectStore GET #{url} failed (#{resp.status_code}): #{body}")
          end
          resp.body_io.getb_to_end
        end
      end

      def get_if_exists(path : String) : Bytes?
        url = build_url(path)
        HTTP::Client.get(url, headers: build_headers) do |resp|
          if resp.status_code == 404
            resp.body_io.gets_to_end
            nil
          elsif resp.success?
            resp.body_io.getb_to_end
          else
            body = resp.body_io.gets_to_end
            raise Error.new("HttpObjectStore GET #{url} failed (#{resp.status_code}): #{body}")
          end
        end
      end

      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        return Bytes.empty if length <= 0_i64
        start = offset < 0_i64 ? 0_i64 : offset
        end_byte = start + length - 1_i64

        url = build_url(path)
        headers = build_headers
        headers["Range"] = "bytes=#{start}-#{end_byte}"

        HTTP::Client.get(url, headers: headers) do |resp|
          case resp.status_code
          when 206
            resp.body_io.getb_to_end
          when 200
            data = resp.body_io.getb_to_end
            return Bytes.empty if start >= data.size.to_i64
            actual_len = Math.min(length, data.size.to_i64 - start).to_i32
            result = Bytes.new(actual_len)
            data[start.to_i32, actual_len].copy_to(result)
            result
          when 416
            Bytes.empty
          else
            body = resp.body_io.gets_to_end
            raise Error.new("HttpObjectStore range GET #{url} failed (#{resp.status_code}): #{body}")
          end
        end
      end

      def head_size(path : String) : Int64
        url = build_url(path)
        resp = HTTP::Client.head(url, headers: build_headers)
        unless resp.success?
          raise Error.new("HttpObjectStore HEAD #{url} failed (#{resp.status_code})")
        end
        if cl = resp.headers["Content-Length"]?
          cl.to_i64
        else
          get(path).size.to_i64
        end
      end

      def open_read_io(path : String) : IO
        RangeReadIO.new(self, path)
      end

      def put(path : String, data : Bytes) : Nil
        url = build_url(path)
        headers = build_headers
        headers["Content-Length"] = data.size.to_s
        resp = HTTP::Client.put(url, headers: headers, body: data)
        unless resp.success?
          raise Error.new("HttpObjectStore PUT #{url} failed (#{resp.status_code}): #{resp.body}")
        end
      end

      def put_if_absent(path : String, data : Bytes) : Bool
        url = build_url(path)
        headers = build_headers
        headers["Content-Length"] = data.size.to_s
        headers["If-None-Match"] = "*"
        resp = HTTP::Client.put(url, headers: headers, body: data)
        return true if resp.success?
        return false if resp.status_code == 412 || resp.status_code == 409
        raise Error.new("HttpObjectStore conditional PUT #{url} failed (#{resp.status_code}): #{resp.body}")
      end

      def exists?(path : String) : Bool
        url = build_url(path)
        resp = HTTP::Client.head(url, headers: build_headers)
        resp.success?
      end

      def delete(path : String) : Nil
        url = build_url(path)
        resp = HTTP::Client.delete(url, headers: build_headers)
        return if resp.success? || resp.status_code == 404
        raise Error.new("HttpObjectStore DELETE #{url} failed (#{resp.status_code}): #{resp.body}")
      end

      def list(prefix : String = "") : Array(String)
        url = prefix.empty? ? build_url("") : "#{build_url("")}?prefix=#{URI.encode_www_form(prefix)}"
        resp = HTTP::Client.get(url, headers: build_headers)
        return [] of String unless resp.success?

        content_type = resp.headers["Content-Type"]? || ""
        keys = [] of String
        if content_type.includes?("application/json")
          parsed = JSON.parse(resp.body)
          if arr = parsed.as_a?
            arr.each { |item| item.as_s?.try { |s| keys << s } }
          elsif obj = parsed.as_h?
            if arr2 = obj["keys"]?.try(&.as_a?)
              arr2.each { |item| item.as_s?.try { |s| keys << s } }
            end
          end
        elsif content_type.includes?("text/plain")
          resp.body.each_line do |line|
            trimmed = line.strip
            keys << trimmed unless trimmed.empty?
          end
        end

        if prefix.empty?
          keys.sort!
        else
          keys.select(&.starts_with?(prefix)).sort!
        end
      rescue JSON::ParseException | IO::Error
        [] of String
      end

      private def build_url(path : String) : String
        return path if path.starts_with?("http://") || path.starts_with?("https://")
        base = @base_url.rstrip('/')
        clean = path.lstrip('/')
        clean.empty? ? "#{base}/" : "#{base}/#{clean}"
      end

      private def build_headers : HTTP::Headers
        @default_headers.dup
      end
    end
  end
end
