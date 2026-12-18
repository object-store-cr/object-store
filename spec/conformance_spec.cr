require "./spec_helper"
require "http/server"
require "file_utils"
require "json"

private class RangeSpyStore
  include Querious::IOStore::ObjectStore

  getter inner : Querious::IOStore::MemoryObjectStore
  getter range_calls = [] of {Int64, Int64}
  getter open_write_calls : Int32 = 0
  getter put_calls : Int32 = 0

  def initialize(@inner : Querious::IOStore::MemoryObjectStore = Querious::IOStore::MemoryObjectStore.new)
  end

  def get(path : String) : Bytes
    @inner.get(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    @range_calls << {offset, length}
    @inner.get_range(path, offset, length)
  end

  def head_size(path : String) : Int64
    @inner.head_size(path)
  end

  def head(path : String) : Querious::IOStore::ObjectMeta
    @inner.head(path)
  end

  def put(path : String, data : Bytes) : Nil
    @put_calls += 1
    @inner.put(path, data)
  end

  def open_write(path : String, &) : Nil
    @open_write_calls += 1
    io = IO::Memory.new
    yield io
    @inner.put(path, io.to_slice)
  end

  def list(prefix : String = "") : Array(String)
    @inner.list(prefix)
  end

  def exists?(path : String) : Bool
    @inner.exists?(path)
  end

  def delete(path : String) : Nil
    @inner.delete(path)
  end
end

private def run_conformance_suite(store : Querious::IOStore::ObjectStore)
  # 1. Missing object contract: NotFoundError everywhere
  store.exists?("does/not/exist.bin").should be_false
  store.get_if_exists("does/not/exist.bin").should be_nil
  expect_raises(Querious::IOStore::NotFoundError) { store.get("does/not/exist.bin") }
  expect_raises(Querious::IOStore::NotFoundError) { store.head("does/not/exist.bin") }
  expect_raises(Querious::IOStore::NotFoundError) { store.head_size("does/not/exist.bin") }
  expect_raises(Querious::IOStore::NotFoundError) { store.get_range("does/not/exist.bin", 0_i64, 4_i64) }
  expect_raises(Querious::IOStore::NotFoundError) { store.get_opts("does/not/exist.bin", Querious::IOStore::GetOptions.new) }
  expect_raises(Querious::IOStore::NotFoundError) { store.open_read_io("does/not/exist.bin") }
  expect_raises(Querious::IOStore::NotFoundError) { store.copy("does/not/exist.bin", "dst.bin") }
  expect_raises(Querious::IOStore::NotFoundError) { store.rename("does/not/exist.bin", "dst.bin") }

  # 2. Put, Get, Head, ObjectMeta, get_range, get_ranges
  payload = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ".to_slice
  store.put("data/sample.bin", payload)
  store.exists?("data/sample.bin").should be_true
  store.get("data/sample.bin").should eq(payload)
  store.get_if_exists("data/sample.bin").should eq(payload)

  meta = store.head("data/sample.bin")
  meta.path.should eq("data/sample.bin")
  meta.size.should eq(payload.size.to_i64)
  meta.e_tag.should_not be_nil
  meta.last_modified.should_not be_nil
  store.head_size("data/sample.bin").should eq(payload.size.to_i64)

  String.new(store.get_range("data/sample.bin", 10_i64, 6_i64)).should eq("ABCDEF")
  store.get_range("data/sample.bin", 100_i64, 5_i64).should eq(Bytes.empty)
  store.get_range("data/sample.bin", 0_i64, 0_i64).should eq(Bytes.empty)

  # get_ranges preserves input order, handles overlaps, zero-len, and EOF clamping
  slices = store.get_ranges(
    "data/sample.bin",
    [{20_i64, 4_i64}, {2_i64, 5_i64}, {4_i64, 4_i64}, {0_i64, 0_i64}, {33_i64, 10_i64}],
    coalesce_gap: 4_i64,
  )
  slices.map { |s| String.new(s) }.should eq(["KLMN", "23456", "4567", "", "XYZ"])

  # 3. PutMode (Create, Update(etag), Overwrite) & GetOptions (if_match, if_none_match)
  m1 = store.put_opts("cas/doc.txt", "v1".to_slice, Querious::IOStore::PutMode::Create)
  m1.size.should eq(2_i64)
  etag1 = m1.e_tag.not_nil!

  # Create on existing fails with PreconditionFailedError
  expect_raises(Querious::IOStore::PreconditionFailedError) do
    store.put_opts("cas/doc.txt", "v1-dup".to_slice, Querious::IOStore::PutMode::Create)
  end

  # Conditional read with matching/mismatching ETags
  String.new(store.get_opts("cas/doc.txt", Querious::IOStore::GetOptions.new(if_match: etag1))).should eq("v1")
  expect_raises(Querious::IOStore::PreconditionFailedError) do
    store.get_opts("cas/doc.txt", Querious::IOStore::GetOptions.new(if_match: "\"wrong-etag\""))
  end
  expect_raises(Querious::IOStore::NotModifiedError) do
    store.get_opts("cas/doc.txt", Querious::IOStore::GetOptions.new(if_none_match: etag1))
  end
  String.new(store.get_opts("cas/doc.txt", Querious::IOStore::GetOptions.new(if_none_match: "\"other\""))).should eq("v1")

  # Conditional Update succeeds with matching ETag and returns new ETag
  m2 = store.put_opts("cas/doc.txt", "v2-updated".to_slice, Querious::IOStore::PutMode.update(etag1))
  m2.size.should eq(10_i64)
  etag2 = m2.e_tag.not_nil!
  etag2.should_not eq(etag1)
  String.new(store.get("cas/doc.txt")).should eq("v2-updated")

  # Stale ETag update fails with PreconditionFailedError
  expect_raises(Querious::IOStore::PreconditionFailedError) do
    store.put_opts("cas/doc.txt", "v3-stale".to_slice, Querious::IOStore::PutMode.update(etag1))
  end
  # Update on missing key fails with PreconditionFailedError
  expect_raises(Querious::IOStore::PreconditionFailedError) do
    store.put_opts("cas/missing.txt", "nope".to_slice, Querious::IOStore::PutMode.update(etag1))
  end

  # Overwrite replaces unconditionally
  m3 = store.put_opts("cas/doc.txt", "v3".to_slice, Querious::IOStore::PutMode::Overwrite)
  m3.size.should eq(2_i64)
  String.new(store.get("cas/doc.txt")).should eq("v3")

  # 4. Copy, copy_if_not_exists, rename
  store.copy("cas/doc.txt", "cas/doc_copy.txt")
  String.new(store.get("cas/doc_copy.txt")).should eq("v3")
  expect_raises(Querious::IOStore::PreconditionFailedError) do
    store.copy_if_not_exists("cas/doc.txt", "cas/doc_copy.txt")
  end
  store.copy_if_not_exists("cas/doc.txt", "cas/doc_unique.txt")
  String.new(store.get("cas/doc_unique.txt")).should eq("v3")

  store.rename("cas/doc_unique.txt", "cas/doc_moved.txt")
  store.exists?("cas/doc_unique.txt").should be_false
  String.new(store.get("cas/doc_moved.txt")).should eq("v3")

  # 5. Recursive list(prefix) including partial prefixes & list_with_delimiter
  store.put("tree/root.txt", "r".to_slice)
  store.put("tree/foo/a.txt", "a".to_slice)
  store.put("tree/foo/sub/b.txt", "b".to_slice)
  store.put("tree/foobar.txt", "fb".to_slice)
  store.put("tree/other/c.txt", "c".to_slice)

  store.list("tree/foo").should eq(["tree/foo/a.txt", "tree/foo/sub/b.txt", "tree/foobar.txt"])
  store.list("tree/foo/").should eq(["tree/foo/a.txt", "tree/foo/sub/b.txt"])
  store.list("tree/foob").should eq(["tree/foobar.txt"])
  store.list("tree/missing").should be_empty

  lr_root = store.list_with_delimiter("tree/")
  lr_root.objects.map(&.path).should eq(["tree/foobar.txt", "tree/root.txt"])
  lr_root.common_prefixes.should eq(["tree/foo/", "tree/other/"])

  lr_foo = store.list_with_delimiter("tree/foo/")
  lr_foo.objects.map(&.path).should eq(["tree/foo/a.txt"])
  lr_foo.common_prefixes.should eq(["tree/foo/sub/"])

  # 6. MultipartUpload (explicit complete, abort, and block form)
  up = store.put_multipart("mp/file1.bin")
  up.put_part("part-1-".to_slice)
  up.put_part("part-2-".to_slice)
  up.put_part("part-3".to_slice)
  up.closed?.should be_false
  up.complete
  up.closed?.should be_true
  String.new(store.get("mp/file1.bin")).should eq("part-1-part-2-part-3")

  aborted = store.put_multipart("mp/aborted.bin")
  aborted.put_part("partial".to_slice)
  aborted.abort
  aborted.closed?.should be_true
  store.exists?("mp/aborted.bin").should be_false

  expect_raises(Exception, "multipart-boom") do
    store.put_multipart("mp/failed.bin") do |u|
      u.put_part("half".to_slice)
      raise "multipart-boom"
    end
  end
  store.exists?("mp/failed.bin").should be_false

  store.put_multipart("mp/block.bin") do |u|
    u.put_part("hello ".to_slice)
    u.put_part("world".to_slice)
  end
  String.new(store.get("mp/block.bin")).should eq("hello world")
end

describe "Cross-Backend ObjectStore Conformance" do
  it "passes full conformance on MemoryObjectStore" do
    run_conformance_suite(Querious::IOStore::MemoryObjectStore.new)
  end

  it "passes full conformance on LocalObjectStore" do
    tmp_dir = File.tempname("querious_conformance_local")
    Dir.mkdir_p(tmp_dir)
    begin
      run_conformance_suite(Querious::IOStore::LocalObjectStore.new(tmp_dir, durable: true))
    ensure
      FileUtils.rm_rf(tmp_dir)
    end
  end

  it "passes full conformance on CachingObjectStore wrapping LocalObjectStore" do
    tmp_dir = File.tempname("querious_conformance_cached")
    Dir.mkdir_p(tmp_dir)
    begin
      inner = Querious::IOStore::LocalObjectStore.new(tmp_dir, durable: true)
      cache = Querious::IOStore::CachingObjectStore.new(
        inner,
        block_size: 16,
        max_memory_bytes: 64_i64 * 1024,
        copy_on_read: true,
      )
      run_conformance_suite(cache)
    ensure
      FileUtils.rm_rf(tmp_dir)
    end
  end

  it "passes full conformance on HttpObjectStore backed by HTTP::Server" do
    mem = Querious::IOStore::MemoryObjectStore.new
    server = HTTP::Server.new do |ctx|
      key = ctx.request.path.lstrip('/')
      case ctx.request.method
      when "PUT"
        body = ctx.request.body.try(&.getb_to_end) || Bytes.empty
        mode = if ctx.request.headers["If-None-Match"]? == "*"
                 Querious::IOStore::PutMode::Create
               elsif im = ctx.request.headers["If-Match"]?
                 Querious::IOStore::PutMode.update(im)
               else
                 Querious::IOStore::PutMode::Overwrite
               end
        begin
          meta = mem.put_opts(key, body, mode)
          ctx.response.headers["ETag"] = meta.e_tag.not_nil! if meta.e_tag
          ctx.response.headers["Last-Modified"] = HTTP.format_time(meta.last_modified.not_nil!) if meta.last_modified
          ctx.response.status_code = 200
        rescue Querious::IOStore::PreconditionFailedError
          ctx.response.status_code = 412
          ctx.response.print("PreconditionFailed")
        end
      when "HEAD"
        begin
          meta = mem.head(key)
          ctx.response.headers["Content-Length"] = meta.size.to_s
          ctx.response.headers["ETag"] = meta.e_tag.not_nil! if meta.e_tag
          ctx.response.headers["Last-Modified"] = HTTP.format_time(meta.last_modified.not_nil!) if meta.last_modified
          ctx.response.status_code = 200
        rescue Querious::IOStore::NotFoundError
          ctx.response.status_code = 404
        end
      when "GET"
        if key.empty?
          prefix = ctx.request.query_params["prefix"]? || ""
          ctx.response.headers["Content-Type"] = "application/json"
          ctx.response.print(mem.list(prefix).to_json)
        else
          begin
            if range = ctx.request.headers["Range"]?
              data = mem.get(key)
              if range =~ /\Abytes=(\d+)-(\d+)\z/
                s = $1.to_i64
                e = Math.min($2.to_i64, data.size.to_i64 - 1_i64)
                if s >= data.size.to_i64
                  ctx.response.status_code = 416
                else
                  ctx.response.status_code = 206
                  ctx.response.headers["Content-Range"] = "bytes #{s}-#{e}/#{data.size}"
                  ctx.response.write(data[s.to_i32, (e - s + 1).to_i32])
                end
              else
                ctx.response.status_code = 400
              end
            else
              opts = Querious::IOStore::GetOptions.new(
                if_match: ctx.request.headers["If-Match"]?,
                if_none_match: ctx.request.headers["If-None-Match"]?,
              )
              data = mem.get_opts(key, opts)
              meta = mem.head(key)
              ctx.response.headers["ETag"] = meta.e_tag.not_nil! if meta.e_tag
              ctx.response.status_code = 200
              ctx.response.write(data)
            end
          rescue Querious::IOStore::NotFoundError
            ctx.response.status_code = 404
          rescue Querious::IOStore::PreconditionFailedError
            ctx.response.status_code = 412
          rescue Querious::IOStore::NotModifiedError
            ctx.response.status_code = 304
          end
        end
      when "DELETE"
        mem.delete(key)
        ctx.response.status_code = 204
      else
        ctx.response.status_code = 405
      end
    end

    addr = server.bind_tcp("127.0.0.1", 0)
    done = Channel(Nil).new(1)
    spawn do
      begin
        server.listen
      rescue IO::Error
      ensure
        done.send(nil)
      end
    end

    store = Querious::IOStore::HttpObjectStore.new("http://127.0.0.1:#{addr.port}")
    begin
      run_conformance_suite(store)
      store.pooled_connections.should be > 0
    ensure
      store.close
      server.close
      done.receive
    end
  end
end

describe "ObjectStore Coalescing, CachingObjectStore Safety, and HttpObjectStore Hardening" do
  it "coalesces nearby ranges in get_ranges into fewer get_range calls" do
    spy = RangeSpyStore.new
    payload = Bytes.new(1024) { |i| (i & 0xFF).to_u8 }
    spy.put("obj.bin", payload)

    # Ranges [10..20), [30..40) are 10 bytes apart (<= 32 gap -> coalesced into 1 call [10..40)),
    # while [500..520) is 460 bytes away (> 32 gap -> separate 2nd call).
    slices = spy.get_ranges(
      "obj.bin",
      [{500_i64, 20_i64}, {30_i64, 10_i64}, {10_i64, 10_i64}],
      coalesce_gap: 32_i64,
    )

    spy.range_calls.should eq([{10_i64, 30_i64}, {500_i64, 20_i64}])
    slices[0].should eq(payload[500, 20])
    slices[1].should eq(payload[30, 10])
    slices[2].should eq(payload[10, 10])
  end

  it "delegates CachingObjectStore#open_write without buffering via put and protects cache with copy_on_read" do
    spy = RangeSpyStore.new
    cache = Querious::IOStore::CachingObjectStore.new(
      spy,
      block_size: 16,
      max_memory_bytes: 4096_i64,
      copy_on_read: true,
    )

    # open_write delegates directly to inner.open_write (streaming) rather than inner.put
    cache.open_write("streamed.bin") do |io|
      io.write("0123456789ABCDEF0123456789ABCDEF".to_slice)
    end
    spy.open_write_calls.should eq(1)
    spy.put_calls.should eq(0)

    # Mutating returned Bytes from get or get_range MUST NOT corrupt cached entries!
    first_get = cache.get("streamed.bin")
    first_get[0] = 'X'.ord.to_u8
    second_get = cache.get("streamed.bin")
    String.new(second_get[0, 4]).should eq("0123")
    second_get[1] = 'Y'.ord.to_u8
    String.new(cache.get("streamed.bin")[0, 4]).should eq("0123")

    r1 = cache.get_range("streamed.bin", 4_i64, 8_i64)
    r1[0] = 'Z'.ord.to_u8
    String.new(cache.get_range("streamed.bin", 4_i64, 8_i64)).should eq("456789AB")

    # Overwriting via open_write invalidates cached data
    cache.open_write("streamed.bin") do |io|
      io.write("updated-via-stream".to_slice)
    end
    String.new(cache.get("streamed.bin")).should eq("updated-via-stream")
  end

  it "retries 429/503 with backoff and follows 301/302/307/308 redirects in HttpObjectStore" do
    attempts = 0
    redirect_hops = 0

    server = HTTP::Server.new do |ctx|
      case ctx.request.path
      when "/flaky.txt"
        attempts += 1
        if attempts == 1
          ctx.response.status_code = 429
          ctx.response.headers["Retry-After"] = "0"
          ctx.response.print("rate limited")
        elsif attempts == 2
          ctx.response.status_code = 503
          ctx.response.print("unavailable")
        else
          ctx.response.status_code = 200
          ctx.response.print("recovered!")
        end
      when "/redir-301"
        redirect_hops += 1
        ctx.response.status_code = 301
        ctx.response.headers["Location"] = "/redir-307"
      when "/redir-307"
        redirect_hops += 1
        ctx.response.status_code = 307
        ctx.response.headers["Location"] = "/final.txt"
      when "/final.txt"
        ctx.response.status_code = 200
        ctx.response.print("reached-destination")
      when "/loop"
        ctx.response.status_code = 302
        ctx.response.headers["Location"] = "/loop"
      else
        ctx.response.status_code = 404
      end
    end

    addr = server.bind_tcp("127.0.0.1", 0)
    done = Channel(Nil).new(1)
    spawn do
      begin
        server.listen
      rescue IO::Error
      ensure
        done.send(nil)
      end
    end

    store = Querious::IOStore::HttpObjectStore.new(
      "http://127.0.0.1:#{addr.port}",
      max_retries: 3,
      base_backoff_ms: 5,
      max_redirects: 3,
      connect_timeout: 5.seconds,
      read_timeout: 5.seconds,
    )
    begin
      String.new(store.get("flaky.txt")).should eq("recovered!")
      attempts.should eq(3)

      String.new(store.get("redir-301")).should eq("reached-destination")
      redirect_hops.should eq(2)

      expect_raises(Querious::Error, /exceeded max redirects/) do
        store.get("loop")
      end
    ensure
      store.close
      server.close
      done.receive
    end
  end
end
