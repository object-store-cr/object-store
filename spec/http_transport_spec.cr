require "./spec_helper"
require "http/server"

describe ObjectStore::HttpConnectionPool do
  it "reuses keep-alive connections, enforces idle_timeout, and rejects checkout after close" do
    server = HTTP::Server.new do |ctx|
      if ctx.request.path == "/notfound"
        ctx.response.status = HTTP::Status::NOT_FOUND
        ctx.response.print("missing")
      else
        ctx.response.status = HTTP::Status::OK
        ctx.response.print("ok")
      end
    end
    addr = server.bind_tcp("127.0.0.1", 0)
    spawn { server.listen }

    pool = ObjectStore::HttpConnectionPool.new(
      host: "127.0.0.1",
      port: addr.port,
      idle_timeout: 60.seconds,
    )

    begin
      req1 = HTTP::Request.new("GET", "/ok")
      body1 = ObjectStore::HttpTransport.exec_pooled(pool, req1) { |resp| ObjectStore::HttpTransport.read_body_string(resp) }
      body1.should eq("ok")
      pool.created_count.should eq(1_i64)
      pool.idle_size.should eq(1)

      # ObjectStore::Error preserves keep-alive connection after draining body
      req2 = HTTP::Request.new("GET", "/notfound")
      expect_raises(ObjectStore::NotFoundError) do
        ObjectStore::HttpTransport.exec_pooled(pool, req2) do |resp|
          raise ObjectStore::NotFoundError.new("notfound") if resp.status_code == 404
        end
      end
      pool.created_count.should eq(1_i64)
      pool.idle_size.should eq(1)

      # Subsequent request reuses the same connection
      req3 = HTTP::Request.new("GET", "/ok")
      bytes = ObjectStore::HttpTransport.exec_pooled(pool, req3) { |resp| ObjectStore::HttpTransport.read_body_bytes(resp) }
      String.new(bytes).should eq("ok")
      pool.created_count.should eq(1_i64)
    ensure
      pool.close
      server.close
    end

    pool.closed?.should be_true
    expect_raises(IO::Error, /closed/) do
      pool.checkout
    end
  end

  it "evicts idle connections older than idle_timeout" do
    server = HTTP::Server.new do |ctx|
      ctx.response.status = HTTP::Status::OK
      ctx.response.print("hi")
    end
    addr = server.bind_tcp("127.0.0.1", 0)
    spawn { server.listen }

    pool = ObjectStore::HttpConnectionPool.new(
      host: "127.0.0.1",
      port: addr.port,
      idle_timeout: 10.milliseconds,
    )

    begin
      req = HTTP::Request.new("GET", "/hi")
      ObjectStore::HttpTransport.exec_pooled(pool, req) { |resp| ObjectStore::HttpTransport.read_body_string(resp) }
      pool.created_count.should eq(1_i64)

      sleep 25.milliseconds
      ObjectStore::HttpTransport.exec_pooled(pool, req) { |resp| ObjectStore::HttpTransport.read_body_string(resp) }
      pool.created_count.should eq(2_i64)
    ensure
      pool.close
      server.close
    end
  end
end

describe ObjectStore::HttpTransport do
  it "parses integer and HTTP-date Retry-After headers with upper cap" do
    ObjectStore::HttpTransport.parse_retry_after("5", 30_000_i64).should eq(5.seconds)
    ObjectStore::HttpTransport.parse_retry_after("999999", 30_000_i64).should eq(30.seconds)
    ObjectStore::HttpTransport.parse_retry_after("0", 30_000_i64).should eq(Time::Span.zero)
    ObjectStore::HttpTransport.parse_retry_after(nil, 30_000_i64).should be_nil

    future = HTTP.format_time(Time.utc + 10.seconds)
    parsed = ObjectStore::HttpTransport.parse_retry_after(future, 30_000_i64)
    parsed.should_not be_nil
    parsed.not_nil!.total_seconds.should be_close(10.0, 2.0)

    far_future = HTTP.format_time(Time.utc + 1.hour)
    ObjectStore::HttpTransport.parse_retry_after(far_future, 30_000_i64).should eq(30.seconds)
  end

  it "computes bounded backoff without overflow" do
    delay = ObjectStore::HttpTransport.compute_backoff(100, 100_i64, 5_000_i64)
    delay.should be <= 5.seconds
    delay.should be >= 2.5.seconds

    ra_delay = ObjectStore::HttpTransport.compute_backoff(0, 100_i64, 5_000_i64, 10.seconds)
    ra_delay.should eq(5.seconds)
  end
end
