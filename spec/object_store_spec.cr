require "./spec_helper"
require "http/server"
require "file_utils"

private class CountingObjectStore
  include ObjectStore

  getter inner : ObjectStore::MemoryObjectStore
  getter get_calls : Int32 = 0
  getter get_range_calls : Int32 = 0
  getter head_size_calls : Int32 = 0
  getter exists_calls : Int32 = 0
  getter requested_ranges : Array({Int64, Int64}) = [] of {Int64, Int64}

  def initialize(@inner : ObjectStore::MemoryObjectStore = ObjectStore::MemoryObjectStore.new)
  end

  def get(path : String) : Bytes
    @get_calls += 1
    @inner.get(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    @get_range_calls += 1
    @requested_ranges << {offset, length}
    @inner.get_range(path, offset, length)
  end

  def head_size(path : String) : Int64
    @head_size_calls += 1
    @inner.head_size(path)
  end

  def put(path : String, data : Bytes) : Nil
    @inner.put(path, data)
  end

  def list(prefix : String = "") : Array(String)
    @inner.list(prefix)
  end

  def exists?(path : String) : Bool
    @exists_calls += 1
    @inner.exists?(path)
  end

  def delete(path : String) : Nil
    @inner.delete(path)
  end
end

describe "ObjectStore Range & Head Operations" do
  it "supports get_range and head_size on MemoryObjectStore and LocalObjectStore" do
    payload = "0123456789ABCDEF".to_slice

    mem = ObjectStore::MemoryObjectStore.new
    mem.put("data.bin", payload)
    mem.head_size("data.bin").should eq(16_i64)
    String.new(mem.get_range("data.bin", 4_i64, 6_i64)).should eq("456789")
    String.new(mem.get_range("data.bin", 12_i64, 100_i64)).should eq("CDEF")
    mem.get_range("data.bin", 100_i64, 5_i64).should eq(Bytes.empty)
    mem.get_range("data.bin", 0_i64, 0_i64).should eq(Bytes.empty)

    tmp_dir = File.tempname("querious_local_store")
    Dir.mkdir_p(tmp_dir)
    begin
      local = ObjectStore::LocalObjectStore.new(tmp_dir)
      local.put("sub/data.bin", payload)
      local.head_size("sub/data.bin").should eq(16_i64)
      String.new(local.get_range("sub/data.bin", 2_i64, 5_i64)).should eq("23456")
      String.new(local.get_range("sub/data.bin", 14_i64, 10_i64)).should eq("EF")
      local.get_range("sub/data.bin", 50_i64, 5_i64).should eq(Bytes.empty)
    ensure
      FileUtils.rm_rf(tmp_dir)
    end
  end

  it "defines PreconditionFailedError as a subclass of ObjectStore::Error and Exception" do
    err = ObjectStore::PreconditionFailedError.new("already exists")
    err.should be_a(ObjectStore::Error)
    err.should be_a(Exception)
    err.message.should eq("already exists")
  end
end

describe "MemoryObjectStore CAS & batch delete" do
  it "supports atomic put_if_absent and delete_many" do
    store = ObjectStore::InMemoryObjectStore.new
    store.should be_a(ObjectStore::MemoryObjectStore)

    store.put_if_absent("manifest/0001.json", "v1".to_slice).should be_true
    store.put_if_absent("manifest/0001.json", "v2".to_slice).should be_false
    String.new(store.get("manifest/0001.json")).should eq("v1")

    store.delete("manifest/0001.json")
    store.put_if_absent("manifest/0001.json", "v2".to_slice).should be_true
    String.new(store.get("manifest/0001.json")).should eq("v2")

    store.put("a", "1".to_slice)
    store.put("b", "2".to_slice)
    store.put("c", "3".to_slice)
    store.delete_many(["a", "b", "missing"]).should eq(3)
    store.exists?("a").should be_false
    store.exists?("b").should be_false
    store.exists?("c").should be_true
  end

  it "allows only one winner under concurrent put_if_absent" do
    store = ObjectStore::MemoryObjectStore.new
    ch = Channel({Int32, Bool}).new(16)
    16.times do |i|
      spawn do
        won = store.put_if_absent("lease/compaction", "worker-#{i}".to_slice)
        ch.send({i, won})
      end
    end

    winners = [] of Int32
    16.times do
      i, won = ch.receive
      winners << i if won
    end

    winners.size.should eq(1)
    String.new(store.get("lease/compaction")).should eq("worker-#{winners[0]}")
  end
end

describe "LocalObjectStore Durability & Atomic CAS" do
  it "writes atomically via temp file + fsync + rename leaving no temp files" do
    tmp_dir = File.tempname("querious_local_durable")
    Dir.mkdir_p(tmp_dir)
    begin
      local = ObjectStore::LocalObjectStore.new(tmp_dir)
      local.durable?.should be_true

      local.put("manifests/0001.json", "first-version".to_slice)
      String.new(local.get("manifests/0001.json")).should eq("first-version")

      local.put("manifests/0001.json", "second-version".to_slice)
      String.new(local.get("manifests/0001.json")).should eq("second-version")

      # No sibling .tmp.* files left behind
      Dir.children(File.join(tmp_dir, "manifests")).should eq(["0001.json"])

      # Failed open_write cleans up temp file and preserves original target
      expect_raises(Exception, "boom") do
        local.open_write("manifests/0001.json") do |io|
          io.write("partial-corrupt".to_slice)
          raise "boom"
        end
      end
      String.new(local.get("manifests/0001.json")).should eq("second-version")
      Dir.children(File.join(tmp_dir, "manifests")).should eq(["0001.json"])
    ensure
      FileUtils.rm_rf(tmp_dir)
    end
  end

  it "supports atomic put_if_absent with concurrent writers and delete_many" do
    tmp_dir = File.tempname("querious_local_cas")
    Dir.mkdir_p(tmp_dir)
    begin
      local = ObjectStore::LocalObjectStore.new(tmp_dir, durable: true)
      local.put_if_absent("locks/leader", "node-a".to_slice).should be_true
      local.put_if_absent("locks/leader", "node-b".to_slice).should be_false
      String.new(local.get("locks/leader")).should eq("node-a")
      Dir.children(File.join(tmp_dir, "locks")).should eq(["leader"])

      # Concurrent race on a fresh path
      ch = Channel({Int32, Bool}).new(16)
      16.times do |i|
        spawn do
          won = local.put_if_absent("locks/race", "node-#{i}".to_slice)
          ch.send({i, won})
        end
      end

      winners = [] of Int32
      16.times do
        i, won = ch.receive
        winners << i if won
      end
      winners.size.should eq(1)
      String.new(local.get("locks/race")).should eq("node-#{winners[0]}")
      Dir.children(File.join(tmp_dir, "locks")).sort!.should eq(["leader", "race"])

      local.delete_many(["locks/leader", "locks/race", "locks/nonexistent"]).should eq(3)
      local.exists?("locks/leader").should be_false
      local.exists?("locks/race").should be_false
    ensure
      FileUtils.rm_rf(tmp_dir)
    end
  end

  it "jails LocalObjectStore#resolve to @root and rejects path traversal and escaping absolute paths" do
    tmp_dir = File.tempname("querious_local_jail")
    Dir.mkdir_p(tmp_dir)
    begin
      local = ObjectStore::LocalObjectStore.new(tmp_dir)

      # Valid relative and nested paths (including double-dot inside filenames)
      local.put("sub/file..name.bin", "ok".to_slice)
      String.new(local.get("sub/file..name.bin")).should eq("ok")
      String.new(local.get("./sub/file..name.bin")).should eq("ok")
      local.list("").should eq(["sub/file..name.bin"])

      # Valid absolute path strictly inside @root
      inside_abs = File.join(File.expand_path(tmp_dir), "sub", "file..name.bin")
      String.new(local.get(inside_abs)).should eq("ok")

      # Path traversal segments must raise ArgumentError across all operations
      traversal_paths = [
        "..",
        "../outside.txt",
        "sub/../../outside.txt",
        "sub/../file..name.bin",
        "sub\\..\\outside.txt",
        "/etc/passwd",
        "//etc/passwd",
        "#{File.expand_path(tmp_dir)}_sibling/evil.txt",
        "bad\0null.txt",
      ]

      traversal_paths.each do |bad|
        expect_raises(ArgumentError) { local.resolve(bad) }
        expect_raises(ArgumentError) { local.get(bad) }
        expect_raises(ArgumentError) { local.put(bad, "x".to_slice) }
        expect_raises(ArgumentError) { local.exists?(bad) }
        expect_raises(ArgumentError) { local.delete(bad) }
        expect_raises(ArgumentError) { local.list(bad) }
      end
    ensure
      FileUtils.rm_rf(tmp_dir)
    end
  end

  it "returns writable Bytes from get, raises NotFoundError on directories, and handles non-normalized list_with_delimiter prefixes" do
    tmp_dir = File.tempname("querious_local_regressions")
    Dir.mkdir_p(tmp_dir)
    begin
      local = ObjectStore::LocalObjectStore.new(tmp_dir, durable: false)
      local.put("tree/root.txt", "hello".to_slice)
      local.put("tree/foo/a.txt", "alpha".to_slice)
      local.put("tree/foobar.txt", "fb".to_slice)

      # Returned Bytes must be writable (not read-only String slice)
      buf = local.get("tree/root.txt")
      buf.read_only?.should be_false
      buf[0] = 'H'.ord.to_u8
      String.new(buf).should eq("Hello")

      # Directory path raises NotFoundError instead of EISDIR
      expect_raises(ObjectStore::NotFoundError) { local.get("tree/foo") }
      expect_raises(ObjectStore::NotFoundError) { local.get_range("tree/foo", 0_i64, 4_i64) }
      expect_raises(ObjectStore::NotFoundError) { local.rename("tree/foo", "tree/bar") }

      # Non-normalized prefix and partial prefix in list_with_delimiter
      lr_dot = local.list_with_delimiter("./tree/")
      lr_dot.objects.map(&.path).should eq(["tree/foobar.txt", "tree/root.txt"])
      lr_dot.common_prefixes.should eq(["tree/foo/"])

      lr_partial = local.list_with_delimiter("tree/foo")
      lr_partial.objects.map(&.path).should eq(["tree/foobar.txt"])
      lr_partial.common_prefixes.should eq(["tree/foo/"])
    ensure
      FileUtils.rm_rf(tmp_dir)
    end
  end
end

describe ObjectStore::RangeReadIO do
  it "seeks to footers and reads ranges with LRU chunk caching without calling get()" do
    backing = CountingObjectStore.new
    # 10 KiB payload with deterministic bytes
    payload = Bytes.new(10 * 1024) { |i| ((i * 31 + 7) & 0xFF).to_u8 }
    # Write a Parquet-like trailing magic + footer marker
    "PAR1".to_slice.copy_to(payload[0, 4])
    "FOOTER_META_DATA".to_slice.copy_to(payload[payload.size - 24, 16])
    IO::ByteFormat::LittleEndian.encode(16_i32, payload[payload.size - 8, 4])
    "PAR1".to_slice.copy_to(payload[payload.size - 4, 4])

    backing.put("table.parquet", payload)

    io = ObjectStore::RangeReadIO.new(
      backing,
      "table.parquet",
      chunk_size: 1024,
      max_cached_chunks: 2,
    )

    backing.head_size_calls.should eq(1)
    backing.get_calls.should eq(0)
    io.size.should eq(10_240_i64)

    # Parquet footer seek pattern: seek(-8, End) -> read len & magic -> seek(-(8 + len), End)
    io.seek(-8, IO::Seek::End)
    io.pos.should eq(10_232_i64)
    footer_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
    footer_len.should eq(16)
    magic = Bytes.new(4)
    io.read_fully(magic)
    String.new(magic).should eq("PAR1")
    backing.get_range_calls.should eq(1)

    # Reading the footer right before the last 8 bytes hits the same cached tail chunk!
    io.seek(-(8 + footer_len), IO::Seek::End)
    footer = Bytes.new(footer_len)
    io.read_fully(footer)
    String.new(footer).should eq("FOOTER_META_DATA")
    backing.get_range_calls.should eq(1)
    io.cache_hit_count.should be > 0_i64

    # Cross-chunk boundary read (bytes 900..1200 spans chunk 0 and chunk 1)
    io.seek(900, IO::Seek::Set)
    span = Bytes.new(300)
    io.read_fully(span)
    span.should eq(payload[900, 300])
    io.pos.should eq(1200_i64)

    # Relative seek & read_byte
    io.seek(-10, IO::Seek::Current)
    io.pos.should eq(1190_i64)
    io.read_byte.should eq(payload[1190])
    io.pos.should eq(1191_i64)

    # Rewind & skip
    io.rewind
    io.pos.should eq(0_i64)
    head_magic = Bytes.new(4)
    io.read_fully(head_magic)
    String.new(head_magic).should eq("PAR1")
    io.skip(10)
    io.pos.should eq(14_i64)

    # Verify LRU eviction (max_cached_chunks = 2)
    io.cached_chunks.should eq(2)
    fetches_before = backing.get_range_calls
    # Touch chunk 0 (offset 0), chunk 1 (offset 1024), touch chunk 0 again (MRU), then chunk 2 (offset 2048 -> evicts chunk 1)
    io.seek(0)
    io.read_byte.should eq(payload[0])
    io.seek(1024)
    io.read_byte.should eq(payload[1024])
    io.seek(10)
    io.read_byte.should eq(payload[10])
    io.seek(2048)
    io.read_byte.should eq(payload[2048])
    fetches_after_chunk2 = backing.get_range_calls
    # Chunk 0 should still be cached
    io.seek(20)
    io.read_byte.should eq(payload[20])
    backing.get_range_calls.should eq(fetches_after_chunk2)
    # Chunk 1 was evicted and must be refetched
    io.seek(1030)
    io.read_byte.should eq(payload[1030])
    backing.get_range_calls.should eq(fetches_after_chunk2 + 1)

    # Large uncached read (> chunk_size) issues a single direct range GET
    io.seek(4096)
    big_buf = Bytes.new(3000)
    fetches_before_big = backing.get_range_calls
    io.read_fully(big_buf)
    big_buf.should eq(payload[4096, 3000])
    backing.get_range_calls.should eq(fetches_before_big + 1)

    # EOF behavior & read-only enforcement
    io.skip_to_end
    io.read(Bytes.new(16)).should eq(0)
    io.read_byte.should be_nil
    expect_raises(IO::Error) { io.write("x".to_slice) }
    expect_raises(ArgumentError) { io.pos = -1 }

    # Never called full get()
    backing.get_calls.should eq(0)

    # Close clears cache and rejects further reads
    io.close
    io.closed?.should be_true
    io.cached_chunks.should eq(0)
    expect_raises(IO::Error) { io.read(Bytes.new(4)) }
  end

  it "validates size >= 0 and guards skip against Int64 overflow" do
    backing = CountingObjectStore.new
    backing.put("small.bin", "0123456789".to_slice)

    expect_raises(ArgumentError) do
      ObjectStore::RangeReadIO.new(backing, "small.bin", size: -1_i64)
    end

    io = ObjectStore::RangeReadIO.new(backing, "small.bin")
    begin
      io.skip(0)
      io.pos.should eq(0_i64)
      io.skip(4)
      io.pos.should eq(4_i64)

      # Skipping Int64::MAX from pos > 0 must raise IO::EOFError without Int64 overflow
      expect_raises(IO::EOFError) { io.skip(Int64::MAX) }
      io.pos.should eq(4_i64)

      io.skip(6)
      io.pos.should eq(10_i64)
      io.skip(0)
      expect_raises(IO::EOFError) { io.skip(1) }
    ensure
      io.close
    end
  end
end

describe ObjectStore::HttpObjectStore do
  it "performs put, put_if_absent, get, get_range, open_read (RangeReadIO), head_size, exists?, list, delete, and delete_many over HTTP" do
    objects = {} of String => Bytes
    observed_ranges = [] of String
    observed_auth = [] of String
    full_gets = [] of String

    server = HTTP::Server.new do |ctx|
      if tok = ctx.request.headers["X-Custom-Token"]?
        observed_auth << tok
      end
      key = ctx.request.path.lstrip('/')

      case ctx.request.method
      when "PUT"
        body = ctx.request.body.try(&.getb_to_end) || Bytes.empty
        if ctx.request.headers["If-None-Match"]? == "*" && objects.has_key?(key)
          ctx.response.status_code = 412
          ctx.response.print("PreconditionFailed")
        else
          objects[key] = body
          ctx.response.status_code = 200
        end
      when "HEAD"
        if data = objects[key]?
          ctx.response.headers["Content-Length"] = data.size.to_s
          ctx.response.status_code = 200
        else
          ctx.response.status_code = 404
        end
      when "GET"
        if key.empty?
          ctx.response.headers["Content-Type"] = "application/json"
          ctx.response.print(objects.keys.sort!.to_json)
        elsif data = objects[key]?
          if range = ctx.request.headers["Range"]?
            observed_ranges << range
            if key == "no-range.bin"
              # Simulate a server ignoring Range header and returning 200 OK
              ctx.response.status_code = 200
              ctx.response.write(data)
            elsif range =~ /\Abytes=(\d+)-(\d+)\z/
              s = $1.to_i
              e = Math.min($2.to_i, data.size - 1)
              if s >= data.size
                ctx.response.status_code = 416
              else
                ctx.response.status_code = 206
                ctx.response.headers["Content-Range"] = "bytes #{s}-#{e}/#{data.size}"
                ctx.response.write(data[s..e])
              end
            end
          else
            full_gets << key
            ctx.response.status_code = 200
            ctx.response.write(data)
          end
        else
          ctx.response.status_code = 404
        end
      when "DELETE"
        objects.delete(key)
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

    begin
      store = ObjectStore::HttpObjectStore.new(
        "http://127.0.0.1:#{addr.port}",
        HTTP::Headers{"X-Custom-Token" => "tok-42"},
      )

      store.exists?("hello.txt").should be_false
      store.put("hello.txt", "Hello, Querious HTTP!".to_slice)
      store.exists?("hello.txt").should be_true
      store.head_size("hello.txt").should eq(21_i64)
      String.new(store.get("hello.txt")).should eq("Hello, Querious HTTP!")

      # Conditional put_if_absent
      store.put_if_absent("cas.txt", "first".to_slice).should be_true
      store.put_if_absent("cas.txt", "second".to_slice).should be_false
      String.new(store.get("cas.txt")).should eq("first")

      # Streaming open_read uses RangeReadIO without issuing a full GET
      full_gets.clear
      store.open_read("hello.txt") do |io|
        io.should be_a(ObjectStore::RangeReadIO)
        io.seek(-5, IO::Seek::End)
        buf = Bytes.new(5)
        io.read_fully(buf)
        String.new(buf).should eq("HTTP!")
      end
      full_gets.should be_empty

      # Range read with 206 Partial Content
      partial = store.get_range("hello.txt", 7_i64, 8_i64)
      String.new(partial).should eq("Querious")
      observed_ranges.should contain("bytes=7-14")

      # Range read with 200 OK fallback slicing
      store.put("no-range.bin", "ABCDEFGHIJ".to_slice)
      fallback = store.get_range("no-range.bin", 3_i64, 4_i64)
      String.new(fallback).should eq("DEFG")

      # Listing and deletion
      store.list.should eq(["cas.txt", "hello.txt", "no-range.bin"])
      store.list("hello").should eq(["hello.txt"])
      store.delete("hello.txt")
      store.exists?("hello.txt").should be_false
      store.delete_many(["cas.txt", "no-range.bin"]).should eq(2)
      store.list.should be_empty

      observed_auth.should_not be_empty
      observed_auth.all? { |t| t == "tok-42" }.should be_true
    ensure
      server.close
      done.receive
    end
  end

  it "raises ObjectStore::Error on 403/500 in exists? and list instead of swallowing errors" do
    server = HTTP::Server.new do |ctx|
      case ctx.request.path
      when "/forbidden.txt"
        ctx.response.status_code = 403
        ctx.response.print("Forbidden") unless ctx.request.method == "HEAD"
      when "/broken.txt"
        ctx.response.status_code = 500
        ctx.response.print("Internal Server Error") unless ctx.request.method == "HEAD"
      when "/"
        ctx.response.status_code = 500
        ctx.response.print("List failed") unless ctx.request.method == "HEAD"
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

    store = ObjectStore::HttpObjectStore.new("http://127.0.0.1:#{addr.port}", max_retries: 0)
    begin
      store.exists?("missing.txt").should be_false
      expect_raises(ObjectStore::Error, /403/) { store.exists?("forbidden.txt") }
      expect_raises(ObjectStore::Error, /500/) { store.exists?("broken.txt") }
      expect_raises(ObjectStore::Error, /500/) { store.list }
    ensure
      store.close
      server.close
      done.receive
    end
  end
end

describe "ObjectStore#get_if_exists & NotFoundError" do
  it "fetches or returns nil in a single RPC without calling exists? across stores" do
    err = ObjectStore::NotFoundError.new("missing")
    err.should be_a(ObjectStore::Error)

    # 1. Default ObjectStore#get_if_exists via CountingObjectStore (single get, zero exists?)
    counting = CountingObjectStore.new
    counting.get_if_exists("absent.bin").should be_nil
    counting.get_calls.should eq(1)
    counting.exists_calls.should eq(0)

    counting.put("present.bin", "payload".to_slice)
    String.new(counting.get_if_exists("present.bin").not_nil!).should eq("payload")
    counting.get_calls.should eq(2)
    counting.exists_calls.should eq(0)

    # 2. MemoryObjectStore override
    mem = ObjectStore::MemoryObjectStore.new
    mem.get_if_exists("nope").should be_nil
    expect_raises(ObjectStore::NotFoundError) { mem.get("nope") }
    mem.put("yes", "ok".to_slice)
    String.new(mem.get_if_exists("yes").not_nil!).should eq("ok")

    # 3. LocalObjectStore override
    tmp_dir = File.tempname("querious_get_if_exists")
    Dir.mkdir_p(tmp_dir)
    begin
      local = ObjectStore::LocalObjectStore.new(tmp_dir)
      local.get_if_exists("missing.json").should be_nil
      local.put("found.json", %({"ok":true}).to_slice)
      String.new(local.get_if_exists("found.json").not_nil!).should eq(%({"ok":true}))
    ensure
      FileUtils.rm_rf(tmp_dir)
    end

    # 4. HttpObjectStore single-GET override (zero HEAD requests)
    head_requests = 0
    get_requests = 0
    objects = {"doc.txt" => "hello-http".to_slice}
    server = HTTP::Server.new do |ctx|
      key = ctx.request.path.lstrip('/')
      case ctx.request.method
      when "HEAD"
        head_requests += 1
        ctx.response.status_code = objects.has_key?(key) ? 200 : 404
      when "GET"
        get_requests += 1
        if data = objects[key]?
          ctx.response.status_code = 200
          ctx.response.write(data)
        else
          ctx.response.status_code = 404
          ctx.response.print("Not Found")
        end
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
    begin
      http = ObjectStore::HttpObjectStore.new("http://127.0.0.1:#{addr.port}")
      http.get_if_exists("missing.txt").should be_nil
      String.new(http.get_if_exists("doc.txt").not_nil!).should eq("hello-http")
      expect_raises(ObjectStore::NotFoundError) { http.get("missing.txt") }
      head_requests.should eq(0)
      get_requests.should eq(3)
    ensure
      server.close
      done.receive
    end
  end
end

describe ObjectStore::ObjectStoreRegistry do
  it "synchronizes concurrent register and resolve calls safely" do
    registry = ObjectStore::ObjectStoreRegistry.new
    default_store, bare_path = registry.resolve("/tmp/file.parquet")
    default_store.should be_a(ObjectStore::LocalObjectStore)
    bare_path.should eq("/tmp/file.parquet")

    expect_raises(ObjectStore::Error, /No ObjectStore registered/) do
      registry.resolve("unknown://bucket/key")
    end

    workers = 16
    done = Channel(Nil).new(workers)
    {% if flag?(:execution_context) %}
      ctx = Fiber::ExecutionContext::Parallel.new("registry-spec", maximum: 4)
    {% end %}

    workers.times do |i|
      work = -> do
        scheme = "custom#{i}"
        store = ObjectStore::MemoryObjectStore.new
        store.put("k", "v#{i}".to_slice)
        registry.register(scheme, store)
        20.times do
          resolved_store, resolved_path = registry.resolve("#{scheme}://dir/file-#{i}.bin")
          resolved_store.should be(store)
          resolved_path.should eq("dir/file-#{i}.bin")
          mem_store, mem_path = registry.resolve("mem://shared")
          mem_store.should be_a(ObjectStore::MemoryObjectStore)
          mem_path.should eq("shared")
        end
        done.send(nil)
      end

      {% if flag?(:execution_context) %}
        ctx.spawn { work.call }
      {% else %}
        spawn { work.call }
      {% end %}
    end

    workers.times { done.receive }
  end
end

describe "LocalObjectStore Isolated I/O Worker Pool" do
  it "supports full CRUD and concurrent operations with io_workers > 0" do
    tmp_dir = File.tempname("querious_local_io_pool")
    Dir.mkdir_p(tmp_dir)
    local = ObjectStore::LocalObjectStore.new(tmp_dir, durable: true, io_workers: 2)
    begin
      local.io_workers.should eq(2)
      {% if flag?(:execution_context) %}
        local.io_pool_active?.should be_true
      {% else %}
        local.io_pool_active?.should be_false
      {% end %}

      local.get_if_exists("missing.bin").should be_nil
      local.put("alpha/one.bin", "0123456789ABCDEF".to_slice)
      local.exists?("alpha/one.bin").should be_true
      local.head_size("alpha/one.bin").should eq(16_i64)
      String.new(local.get("alpha/one.bin")).should eq("0123456789ABCDEF")
      String.new(local.get_if_exists("alpha/one.bin").not_nil!).should eq("0123456789ABCDEF")
      String.new(local.get_range("alpha/one.bin", 4_i64, 6_i64)).should eq("456789")

      local.open_write("alpha/stream.bin") { |io| io.write("streamed-content".to_slice) }
      local.open_read("alpha/stream.bin") { |io| io.gets_to_end }.should eq("streamed-content")

      local.put_if_absent("alpha/cas.bin", "first".to_slice).should be_true
      local.put_if_absent("alpha/cas.bin", "second".to_slice).should be_false
      local.list("alpha").should eq(["alpha/cas.bin", "alpha/one.bin", "alpha/stream.bin"])

      # Concurrent burst across fibers / parallel execution context
      workers = 16
      done = Channel(Exception?).new(workers)
      {% if flag?(:execution_context) %}
        ctx = Fiber::ExecutionContext::Parallel.new("local-io-spec", maximum: 4)
      {% end %}

      workers.times do |i|
        work = -> do
          err : Exception? = nil
          begin
            path = "concurrent/file-#{i}.bin"
            payload = "worker-#{i}-payload".to_slice
            local.put(path, payload)
            local.get(path).should eq(payload)
            local.get_if_exists(path).should eq(payload)
            local.head_size(path).should eq(payload.size.to_i64)
            String.new(local.get_range(path, 0_i64, 6_i64)).should eq("worker")
          rescue ex
            err = ex
          ensure
            done.send(err)
          end
        end

        {% if flag?(:execution_context) %}
          ctx.spawn { work.call }
        {% else %}
          spawn { work.call }
        {% end %}
      end
      workers.times do
        if err = done.receive
          raise err
        end
      end

      local.list("concurrent").size.should eq(workers)
      local.delete("alpha/one.bin")
      local.exists?("alpha/one.bin").should be_false
      local.get_if_exists("alpha/one.bin").should be_nil

      local.close
      local.closed?.should be_true
      local.io_pool_active?.should be_false
    ensure
      local.close
      FileUtils.rm_rf(tmp_dir)
    end
  end
end

describe "LocalObjectStore Read-Only mmap LRU Cache" do
  it "supports CRUD, get_range, mmap_get_range, with_mapped_slice, MmapReadIO, and small-file fallback" do
    tmp_dir = File.tempname("querious_local_mmap_crud")
    Dir.mkdir_p(tmp_dir)
    local = ObjectStore::LocalObjectStore.new(
      tmp_dir,
      durable: false,
      use_mmap: true,
      max_mmap_entries: 8,
      min_mmap_size: 4096_i64,
    )
    begin
      local.use_mmap?.should be_true
      local.max_mmap_entries.should eq(8)
      local.min_mmap_size.should eq(4096_i64)

      # Small file (< min_mmap_size) bypasses mmap cache cleanly
      local.put("small.bin", "tiny-payload".to_slice)
      String.new(local.get("small.bin")).should eq("tiny-payload")
      String.new(local.get_range("small.bin", 5_i64, 7_i64)).should eq("payload")
      local.with_mapped_slice("small.bin") { |s| String.new(s) }.should eq("tiny-payload")
      local.mmap_cache_size.should eq(0)

      # Empty file bypasses mmap cache cleanly
      local.put("empty.bin", Bytes.empty)
      local.get("empty.bin").should eq(Bytes.empty)
      local.get_range("empty.bin", 0_i64, 16_i64).should eq(Bytes.empty)
      local.mmap_cache_size.should eq(0)

      # Large file (>= min_mmap_size) populates mmap cache and hits on subsequent reads
      payload = Bytes.new(16 * 1024) { |i| ((i * 37 + 13) & 0xFF).to_u8 }
      local.put("big/data.bin", payload)

      local.get("big/data.bin").should eq(payload)
      {% if flag?(:unix) %}
        local.mmap_cache_size.should eq(1)
        local.mmap_miss_count.should eq(1_i64)
        local.mmap_hit_count.should eq(0_i64)
      {% end %}

      # get_range and mmap_get_range hit the cached mapping
      local.get_range("big/data.bin", 100_i64, 256_i64).should eq(payload[100, 256])
      local.mmap_get_range("big/data.bin", 16_000_i64, 1000_i64).should eq(payload[16_000, 384])
      local.get_range("big/data.bin", 20_000_i64, 10_i64).should eq(Bytes.empty)
      local.get_range("big/data.bin", 0_i64, 0_i64).should eq(Bytes.empty)
      local.get_if_exists("big/data.bin").should eq(payload)
      local.get_if_exists("big/missing.bin").should be_nil
      expect_raises(ObjectStore::NotFoundError) { local.get("big/missing.bin") }
      expect_raises(ObjectStore::NotFoundError) { local.get_range("big/missing.bin", 0_i64, 8_i64) }

      # Zero-copy with_mapped_slice & with_mapped_range
      local.with_mapped_slice("big/data.bin") do |slice|
        slice.size.should eq(payload.size)
        slice.should eq(payload)
      end
      local.with_mapped_range("big/data.bin", 4096_i64, 512_i64) do |slice|
        slice.should eq(payload[4096, 512])
      end

      # open_read yields MmapReadIO supporting seek, read, read_byte, slice_at
      local.open_read("big/data.bin") do |io|
        {% if flag?(:unix) %}
          io.should be_a(ObjectStore::LocalObjectStore::MmapReadIO)
          mio = io.as(ObjectStore::LocalObjectStore::MmapReadIO)
          mio.size.should eq(payload.size.to_i64)
          mio.slice_at(500_i64, 64).should eq(payload[500, 64])
        {% end %}
        io.seek(-16, IO::Seek::End)
        tail = Bytes.new(16)
        io.read_fully(tail)
        tail.should eq(payload[payload.size - 16, 16])
        io.rewind
        io.read_byte.should eq(payload[0])
        expect_raises(IO::Error) { io.write("x".to_slice) }
      end

      {% if flag?(:unix) %}
        local.mmap_hit_count.should be >= 6_i64
      {% end %}

      # RangeReadIO works transparently over mmap-backed LocalObjectStore
      rio = ObjectStore::RangeReadIO.new(local, "big/data.bin", chunk_size: 2048, max_cached_chunks: 4)
      begin
        rio.size.should eq(payload.size.to_i64)
        rio.seek(4090)
        span = Bytes.new(300)
        rio.read_fully(span)
        span.should eq(payload[4090, 300])
        rio.seek(-32, IO::Seek::End)
        tail2 = Bytes.new(32)
        rio.read_fully(tail2)
        tail2.should eq(payload[payload.size - 32, 32])
      ensure
        rio.close
      end
    ensure
      local.close
      FileUtils.rm_rf(tmp_dir)
    end
  end

  it "invalidates stale mappings on put, open_write, rename, external overwrite, and delete (safely waiting for active readers)" do
    tmp_dir = File.tempname("querious_local_mmap_inval")
    Dir.mkdir_p(tmp_dir)
    local = ObjectStore::LocalObjectStore.new(
      tmp_dir,
      durable: false,
      use_mmap: true,
      max_mmap_entries: 16,
      min_mmap_size: 4096_i64,
    )
    begin
      v1 = Bytes.new(8192, 0x11_u8)
      v2 = Bytes.new(8192, 0x22_u8)
      v3 = Bytes.new(10_240, 0x33_u8)
      v4 = Bytes.new(8192, 0x44_u8)

      local.put("obj.bin", v1)
      local.get_range("obj.bin", 0_i64, 16_i64).should eq(v1[0, 16])
      {% if flag?(:unix) %}
        local.mmap_cache_size.should eq(1)
      {% end %}

      # 1. Overwrite via put() while an active reader holds a mapped slice:
      #    active reader continues seeing v1 safely; unmap happens once reader exits!
      unmaps_before = local.mmap_unmap_count
      local.with_mapped_slice("obj.bin") do |slice_v1|
        local.put("obj.bin", v2)
        {% if flag?(:unix) %}
          # Cache entry was dropped, but refcount > 0 until block exits
          local.mmap_cache_size.should eq(0)
          local.mmap_unmap_count.should eq(unmaps_before)
        {% end %}
        slice_v1[0].should eq(0x11_u8)
        slice_v1[8191].should eq(0x11_u8)
      end
      {% if flag?(:unix) %}
        local.mmap_unmap_count.should eq(unmaps_before + 1_i64)
      {% end %}
      local.get_range("obj.bin", 0_i64, 16_i64).should eq(v2[0, 16])

      # 2. Overwrite via open_write() invalidates cached mapping
      local.open_write("obj.bin") { |io| io.write(v3) }
      local.get("obj.bin").should eq(v3)
      local.get_range("obj.bin", 9000_i64, 16_i64).should eq(v3[9000, 16])

      # 3. External atomic file replacement on disk (bypassing LocalObjectStore)
      #    is detected via stat (ino / size / mtime_ns) and never served stale!
      full = local.resolve("obj.bin")
      ext_tmp = "#{full}.external"
      File.write(ext_tmp, v4)
      File.rename(ext_tmp, full)
      local.get_range("obj.bin", 0_i64, 16_i64).should eq(v4[0, 16])
      local.get("obj.bin").should eq(v4)

      # 4. rename() invalidates both source and destination
      local.put("dest.bin", v1)
      local.get_range("dest.bin", 0_i64, 8_i64).should eq(v1[0, 8])
      local.rename("obj.bin", "dest.bin")
      local.exists?("obj.bin").should be_false
      local.get_range("dest.bin", 0_i64, 16_i64).should eq(v4[0, 16])

      # 5. delete() evicts and unmaps entry
      unmaps_before_del = local.mmap_unmap_count
      local.delete("dest.bin")
      {% if flag?(:unix) %}
        local.mmap_cache_size.should eq(0)
        local.mmap_unmap_count.should eq(unmaps_before_del + 1_i64)
      {% end %}
      expect_raises(ObjectStore::NotFoundError) { local.get_range("dest.bin", 0_i64, 8_i64) }
    ensure
      local.close
      FileUtils.rm_rf(tmp_dir)
    end
  end

  it "enforces bounded LRU eviction, unmaps on close, and handles concurrent readers safely" do
    tmp_dir = File.tempname("querious_local_mmap_lru")
    Dir.mkdir_p(tmp_dir)
    local = ObjectStore::LocalObjectStore.new(
      tmp_dir,
      durable: false,
      use_mmap: true,
      max_mmap_entries: 2,
      min_mmap_size: 4096_i64,
    )
    begin
      a = Bytes.new(4096, 0xAA_u8)
      b = Bytes.new(4096, 0xBB_u8)
      c = Bytes.new(4096, 0xCC_u8)
      local.put("a.bin", a)
      local.put("b.bin", b)
      local.put("c.bin", c)

      # Populate A, then B (cache = [A, B])
      local.get_range("a.bin", 0_i64, 4_i64).should eq(a[0, 4])
      local.get_range("b.bin", 0_i64, 4_i64).should eq(b[0, 4])
      # Touch A again -> promotes A to MRU (cache = [B, A])
      local.get_range("a.bin", 10_i64, 4_i64).should eq(a[10, 4])
      # Load C -> evicts B (cache = [A, C])
      local.get_range("c.bin", 0_i64, 4_i64).should eq(c[0, 4])

      {% if flag?(:unix) %}
        local.mmap_cache_size.should eq(2)
        local.mmap_eviction_count.should eq(1_i64)
        local.mmap_unmap_count.should eq(1_i64)

        # A must still be a cache hit!
        misses_before_a = local.mmap_miss_count
        local.get_range("a.bin", 20_i64, 4_i64).should eq(a[20, 4])
        local.mmap_miss_count.should eq(misses_before_a)

        # B was evicted and must be a miss (evicting C)!
        local.get_range("b.bin", 20_i64, 4_i64).should eq(b[20, 4])
        local.mmap_miss_count.should eq(misses_before_a + 1_i64)
        local.mmap_eviction_count.should eq(2_i64)
      {% end %}

      # Concurrent multi-fiber reads across LRU evictions
      workers = 12
      done = Channel(Exception?).new(workers)
      {% if flag?(:execution_context) %}
        ctx = Fiber::ExecutionContext::Parallel.new("mmap-lru-spec", maximum: 4)
      {% end %}
      workers.times do |i|
        work = -> do
          err : Exception? = nil
          begin
            names = ["a.bin", "b.bin", "c.bin"]
            expected = [0xAA_u8, 0xBB_u8, 0xCC_u8]
            20.times do |step|
              idx = (i + step) % 3
              slice = local.get_range(names[idx], (step * 64).to_i64, 64_i64)
              slice.size.should eq(64)
              slice[0].should eq(expected[idx])
              local.with_mapped_slice(names[idx]) do |ms|
                ms.size.should eq(4096)
                ms[4095].should eq(expected[idx])
              end
            end
          rescue ex
            err = ex
          ensure
            done.send(err)
          end
        end
        {% if flag?(:execution_context) %}
          ctx.spawn { work.call }
        {% else %}
          spawn { work.call }
        {% end %}
      end
      workers.times do
        if err = done.receive
          raise err
        end
      end

      # close() unmaps every remaining cached entry
      cached_before_close = local.mmap_cache_size
      unmaps_before_close = local.mmap_unmap_count
      local.close
      local.closed?.should be_true
      local.mmap_cache_size.should eq(0)
      {% if flag?(:unix) %}
        local.mmap_unmap_count.should eq(unmaps_before_close + cached_before_close.to_i64)
      {% end %}
    ensure
      local.close
      FileUtils.rm_rf(tmp_dir)
    end
  end
end
