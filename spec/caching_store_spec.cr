require "./spec_helper"
require "file_utils"

private class CacheCountingStore
  include ObjectStore

  getter inner : ObjectStore::MemoryObjectStore
  @mutex = Sync::Mutex.new
  @get_calls = 0
  @get_if_exists_calls = 0
  @get_range_calls = 0
  @head_size_calls = 0
  @exists_calls = 0
  @requested_ranges = [] of {String, Int64, Int64}

  def initialize(@inner : ObjectStore::MemoryObjectStore = ObjectStore::MemoryObjectStore.new)
  end

  def get_calls : Int32
    @mutex.synchronize { @get_calls }
  end

  def get_if_exists_calls : Int32
    @mutex.synchronize { @get_if_exists_calls }
  end

  def get_range_calls : Int32
    @mutex.synchronize { @get_range_calls }
  end

  def head_size_calls : Int32
    @mutex.synchronize { @head_size_calls }
  end

  def exists_calls : Int32
    @mutex.synchronize { @exists_calls }
  end

  def requested_ranges : Array({String, Int64, Int64})
    @mutex.synchronize { @requested_ranges.dup }
  end

  def get(path : String) : Bytes
    @mutex.synchronize { @get_calls += 1 }
    @inner.get(path)
  end

  def get_if_exists(path : String) : Bytes?
    @mutex.synchronize { @get_if_exists_calls += 1 }
    @inner.get_if_exists(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    @mutex.synchronize do
      @get_range_calls += 1
      @requested_ranges << {path, offset, length}
    end
    @inner.get_range(path, offset, length)
  end

  def head_size(path : String) : Int64
    @mutex.synchronize { @head_size_calls += 1 }
    @inner.head_size(path)
  end

  def put(path : String, data : Bytes) : Nil
    @inner.put(path, data)
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    @inner.put_if_absent(path, data)
  end

  def list(prefix : String = "") : Array(String)
    @inner.list(prefix)
  end

  def exists?(path : String) : Bool
    @mutex.synchronize { @exists_calls += 1 }
    @inner.exists?(path)
  end

  def delete(path : String) : Nil
    @inner.delete(path)
  end

  def delete_many(paths : Array(String)) : Int32
    @inner.delete_many(paths)
  end
end

describe ObjectStore::CachingObjectStore do
  it "caches head_size in a bounded LRU and evicts oldest entries" do
    backing = CacheCountingStore.new
    backing.put("a.parquet", Bytes.new(100, 1_u8))
    backing.put("b.parquet", Bytes.new(200, 2_u8))
    backing.put("c.parquet", Bytes.new(300, 3_u8))

    cache = ObjectStore::CachingObjectStore.new(backing, max_head_entries: 2)

    cache.head_size("a.parquet").should eq(100_i64)
    cache.head_size("a.parquet").should eq(100_i64)
    backing.head_size_calls.should eq(1)
    cache.cache_hits.should eq(1_i64)
    cache.cache_misses.should eq(1_i64)

    cache.head_size("b.parquet").should eq(200_i64)
    # Touch a.parquet so b.parquet becomes LRU
    cache.head_size("a.parquet").should eq(100_i64)
    # Insert c.parquet -> evicts b.parquet
    cache.head_size("c.parquet").should eq(300_i64)
    cache.head_cache_size.should eq(2)
    cache.evictions.should eq(1_i64)

    # a.parquet still hits
    calls_before = backing.head_size_calls
    cache.head_size("a.parquet").should eq(100_i64)
    backing.head_size_calls.should eq(calls_before)

    # b.parquet was evicted -> re-fetched from backing
    cache.head_size("b.parquet").should eq(200_i64)
    backing.head_size_calls.should eq(calls_before + 1)
  end

  it "caches small objects via get/get_if_exists with metadata_ttl on mutable paths and permanent caching on immutable paths" do
    backing = CacheCountingStore.new
    backing.put("table/_manifest/latest.json", %({"v":1}).to_slice)
    backing.put("table/part-001.cidx", "companion-index-bytes".to_slice)
    backing.put("table/large.bin", Bytes.new(2048, 7_u8))

    cache = ObjectStore::CachingObjectStore.new(
      backing,
      max_memory_bytes: 64_i64 * 1024,
      max_object_cache_bytes: 1024_i64,
      metadata_ttl: 50.milliseconds,
    )

    # Immutable .cidx cached permanently
    String.new(cache.get_if_exists("table/part-001.cidx").not_nil!).should eq("companion-index-bytes")
    String.new(cache.get("table/part-001.cidx")).should eq("companion-index-bytes")
    backing.get_if_exists_calls.should eq(1)
    backing.get_calls.should eq(0)
    backing.exists_calls.should eq(0)

    # Missing object returns nil cleanly without caching as present
    cache.get_if_exists("table/missing.fts").should be_nil
    backing.get_if_exists_calls.should eq(2)
    backing.exists_calls.should eq(0)

    # Large object (> max_object_cache_bytes) bypasses whole-object cache
    cache.get("table/large.bin").size.should eq(2048)
    cache.get("table/large.bin").size.should eq(2048)
    backing.get_calls.should eq(2)

    # Mutable _manifest/latest.json hits within TTL, then refreshes after TTL
    String.new(cache.get("table/_manifest/latest.json")).should eq(%({"v":1}))
    backing.get_calls.should eq(3)
    # Out-of-band update on backing (e.g. another node committed v2)
    backing.put("table/_manifest/latest.json", %({"v":2}).to_slice)
    # Within TTL -> still serves cached v1
    String.new(cache.get("table/_manifest/latest.json")).should eq(%({"v":1}))
    backing.get_calls.should eq(3)

    # Wait for metadata_ttl to expire
    sleep 70.milliseconds
    String.new(cache.get("table/_manifest/latest.json")).should eq(%({"v":2}))
    backing.get_calls.should eq(4)

    # Meanwhile immutable .cidx did NOT expire!
    String.new(cache.get("table/part-001.cidx")).should eq("companion-index-bytes")
    backing.get_calls.should eq(4)
  end

  it "shares aligned block and head_size cache across multiple RangeReadIO opens" do
    backing = CacheCountingStore.new
    payload = Bytes.new(10 * 1024) { |i| ((i * 29 + 11) & 0xFF).to_u8 }
    "PAR1".to_slice.copy_to(payload[0, 4])
    "SHARED_FOOTER_16".to_slice.copy_to(payload[payload.size - 20, 16])
    "PAR1".to_slice.copy_to(payload[payload.size - 4, 4])
    backing.put("warehouse/data.parquet", payload)

    cache = ObjectStore::CachingObjectStore.new(
      backing,
      block_size: 2048,
      max_memory_bytes: 64_i64 * 1024,
    )

    # Query 1: opens RangeReadIO, reads footer + cross-block column slice, then closes RangeReadIO
    cache.open_read("warehouse/data.parquet") do |io|
      io.should be_a(ObjectStore::RangeReadIO)
      io.seek(-20, IO::Seek::End)
      buf = Bytes.new(20)
      io.read_fully(buf)
      String.new(buf).should eq("SHARED_FOOTER_16PAR1")

      io.seek(1900, IO::Seek::Set)
      span = Bytes.new(400)
      io.read_fully(span)
      span.should eq(payload[1900, 400])
    end

    heads_after_q1 = backing.head_size_calls
    ranges_after_q1 = backing.get_range_calls
    heads_after_q1.should eq(1)
    ranges_after_q1.should eq(3) # tail block (idx 4) + block 0 + block 1
    # Verify inner range requests were block-aligned (2048 bytes)
    backing.requested_ranges.each do |_, off, len|
      (off % 2048_i64).should eq(0_i64)
      len.should eq(2048_i64)
    end

    # Query 2 & Query 3: fresh RangeReadIO opens -> ZERO additional HEAD or range GET RPCs!
    2.times do
      cache.open_read("warehouse/data.parquet") do |io|
        io.seek(-20, IO::Seek::End)
        buf = Bytes.new(20)
        io.read_fully(buf)
        String.new(buf).should eq("SHARED_FOOTER_16PAR1")

        io.seek(1900, IO::Seek::Set)
        span = Bytes.new(400)
        io.read_fully(span)
        span.should eq(payload[1900, 400])
      end
    end

    backing.head_size_calls.should eq(heads_after_q1)
    backing.get_range_calls.should eq(ranges_after_q1)
    backing.get_calls.should eq(0)
    cache.cache_hits.should be > 0_i64
  end

  it "uses two-tier NVMe disk cache with SHA-256 keys, atomic writes, warm-start hits, and LRU byte eviction" do
    disk_dir = File.tempname("querious_nvme_cache")
    begin
      backing = CacheCountingStore.new
      payload = Bytes.new(4 * 1024) { |i| ((i * 19 + 3) & 0xFF).to_u8 }
      backing.put("seg/col.vortex", payload)
      backing.put("seg/index.cidx", "small-sidecar-index".to_slice)
      backing.put("seg/_manifest/latest.json", %({"epoch":7}).to_slice)

      # RAM fits only 2 blocks (2048 bytes), Disk fits 4 blocks (4096 bytes)
      cache = ObjectStore::CachingObjectStore.new(
        backing,
        block_size: 1024,
        max_memory_bytes: 2048_i64,
        max_object_cache_bytes: 512_i64,
        disk_cache_dir: disk_dir,
        max_disk_bytes: 4096_i64,
      )

      # Fetch blocks 0, 1, 2 (each 1024 bytes): block 0 is evicted from RAM when block 2 arrives,
      # but all 3 blocks remain on NVMe disk!
      cache.get_range("seg/col.vortex", 0_i64, 1024_i64).should eq(payload[0, 1024])
      cache.get_range("seg/col.vortex", 1024_i64, 1024_i64).should eq(payload[1024, 1024])
      cache.get_range("seg/col.vortex", 2048_i64, 1024_i64).should eq(payload[2048, 1024])
      backing.get_range_calls.should eq(3)
      cache.memory_used_bytes.should eq(2048_i64)
      cache.disk_used_bytes.should eq(3072_i64)
      cache.evictions.should eq(1_i64)

      # Re-reading block 0 misses RAM -> HITS NVMe disk (0 extra backing RPCs!)
      cache.get_range("seg/col.vortex", 0_i64, 1024_i64).should eq(payload[0, 1024])
      backing.get_range_calls.should eq(3)
      cache.disk_hits.should eq(1_i64)

      # Cache immutable small object on disk too, and read mutable manifest (must NOT write to disk)
      String.new(cache.get("seg/index.cidx")).should eq("small-sidecar-index")
      disk_bytes_before_mutable = cache.disk_used_bytes
      String.new(cache.get("seg/_manifest/latest.json")).should eq(%({"epoch":7}))
      cache.disk_used_bytes.should eq(disk_bytes_before_mutable)

      # No leftover .tmp.* files anywhere in disk_dir
      Dir.glob(File.join(disk_dir, "**", "*")).any?(&.includes?(".tmp.")).should be_false

      # Warm-start: brand new CachingObjectStore (empty RAM) hits deterministic SHA-256 disk files!
      warm_cache = ObjectStore::CachingObjectStore.new(
        backing,
        block_size: 1024,
        max_memory_bytes: 2048_i64,
        max_object_cache_bytes: 512_i64,
        disk_cache_dir: disk_dir,
        max_disk_bytes: 4096_i64,
      )
      ranges_before_warm = backing.get_range_calls
      gets_before_warm = backing.get_calls
      warm_cache.get_range("seg/col.vortex", 0_i64, 1024_i64).should eq(payload[0, 1024])
      String.new(warm_cache.get("seg/index.cidx")).should eq("small-sidecar-index")
      backing.get_range_calls.should eq(ranges_before_warm)
      backing.get_calls.should eq(gets_before_warm)
      warm_cache.disk_hits.should eq(2_i64)

      # Disk LRU byte eviction: add more blocks exceeding max_disk_bytes (4096)
      extra = Bytes.new(3 * 1024) { |i| ((i * 7 + 1) & 0xFF).to_u8 }
      backing.put("seg/other.vortex", extra)
      cache.get_range("seg/other.vortex", 0_i64, 1024_i64).should eq(extra[0, 1024])
      cache.get_range("seg/other.vortex", 1024_i64, 1024_i64).should eq(extra[1024, 1024])
      cache.get_range("seg/other.vortex", 2048_i64, 1024_i64).should eq(extra[2048, 1024])

      cache.disk_used_bytes.should be <= 4096_i64
      cache.evictions.should be > 1_i64
    ensure
      FileUtils.rm_rf(disk_dir)
    end
  end

  it "invalidates cached RAM, NVMe disk, and head_size entries on put, put_if_absent, delete, delete_many, and open_write" do
    disk_dir = File.tempname("querious_cache_inv")
    begin
      backing = CacheCountingStore.new
      backing.put("doc/a.bin", "version-1".to_slice)
      backing.put("doc/b.bin", "beta-1".to_slice)

      cache = ObjectStore::CachingObjectStore.new(
        backing,
        block_size: 1024,
        max_memory_bytes: 64_i64 * 1024,
        max_object_cache_bytes: 4096_i64,
        disk_cache_dir: disk_dir,
        max_disk_bytes: 64_i64 * 1024,
      )

      # Populate RAM, disk, and head_size
      String.new(cache.get("doc/a.bin")).should eq("version-1")
      cache.head_size("doc/a.bin").should eq(9_i64)
      String.new(cache.get_range("doc/a.bin", 0_i64, 7_i64)).should eq("version")

      # put invalidates all tiers
      cache.put("doc/a.bin", "version-2-longer".to_slice)
      cache.head_size("doc/a.bin").should eq(16_i64)
      String.new(cache.get("doc/a.bin")).should eq("version-2-longer")
      String.new(cache.get_range("doc/a.bin", 8_i64, 8_i64)).should eq("2-longer")

      # open_write invalidates
      cache.open_write("doc/a.bin") { |io| io.write("v3".to_slice) }
      cache.head_size("doc/a.bin").should eq(2_i64)
      String.new(cache.get("doc/a.bin")).should eq("v3")

      # put_if_absent invalidates cleanly
      cache.put_if_absent("doc/c.bin", "created".to_slice).should be_true
      String.new(cache.get("doc/c.bin")).should eq("created")
      cache.put_if_absent("doc/c.bin", "ignored".to_slice).should be_false
      String.new(cache.get("doc/c.bin")).should eq("created")

      # delete & delete_many invalidate
      cache.delete("doc/a.bin")
      cache.get_if_exists("doc/a.bin").should be_nil

      String.new(cache.get("doc/b.bin")).should eq("beta-1")
      cache.delete_many(["doc/b.bin", "doc/c.bin"]).should eq(2)
      cache.get_if_exists("doc/b.bin").should be_nil
      cache.get_if_exists("doc/c.bin").should be_nil
      cache.disk_used_bytes.should eq(0_i64)
    ensure
      FileUtils.rm_rf(disk_dir)
    end
  end

  it "handles concurrent multi-fiber reads and writes safely across RAM and NVMe disk tiers" do
    disk_dir = File.tempname("querious_cache_conc")
    begin
      backing = CacheCountingStore.new
      payloads = Array(Bytes).new(8) do |idx|
        Bytes.new(3072) { |j| ((idx * 31 + j) & 0xFF).to_u8 }
      end
      payloads.each_with_index { |p, idx| backing.put("part-#{idx}.parquet", p) }

      cache = ObjectStore::CachingObjectStore.new(
        backing,
        block_size: 1024,
        max_memory_bytes: 8_i64 * 1024,
        disk_cache_dir: disk_dir,
        max_disk_bytes: 32_i64 * 1024,
      )

      workers = 16
      done = Channel(Exception?).new(workers)
      {% if flag?(:execution_context) %}
        ctx = Fiber::ExecutionContext::Parallel.new("cache-conc-spec", maximum: 4)
      {% end %}

      workers.times do |w|
        work = -> do
          err : Exception? = nil
          begin
            10.times do |iter|
              idx = (w + iter) % payloads.size
              path = "part-#{idx}.parquet"
              expected = payloads[idx]
              cache.head_size(path).should eq(expected.size.to_i64)
              slice = cache.get_range(path, 500_i64, 1500_i64)
              slice.should eq(expected[500, 1500])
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
      cache.memory_used_bytes.should be >= 0_i64
      cache.memory_used_bytes.should be <= 8_i64 * 1024
      cache.disk_used_bytes.should be >= 0_i64
      cache.disk_used_bytes.should be <= 32_i64 * 1024
      cache.cache_hits.should be > 0_i64
    ensure
      FileUtils.rm_rf(disk_dir)
    end
  end

  it "bypasses caching completely for _leases/, .tombstone, zero-TTL control paths, and custom never_cache_matcher" do
    disk_dir = File.tempname("querious_cache_linear")
    begin
      backing = CacheCountingStore.new
      backing.put("_leases/compactor", "holder-1".to_slice)
      backing.put("tbl/seg-1.tombstone", "del-v1".to_slice)
      backing.put("tbl/_manifest/latest.json", %({"v":1}).to_slice)
      backing.put("tbl/stream/watermark", "100".to_slice)
      backing.put("custom/live.json", "live-1".to_slice)

      # 1. Default linearizable bypass even with positive metadata_ttl
      cache = ObjectStore::CachingObjectStore.new(
        backing,
        metadata_ttl: 5.seconds,
        disk_cache_dir: disk_dir,
        max_disk_bytes: 1_i64 * 1024 * 1024,
      )
      String.new(cache.get("_leases/compactor")).should eq("holder-1")
      String.new(cache.get("tbl/seg-1.tombstone")).should eq("del-v1")
      cache.head_size("_leases/compactor").should eq(8_i64)
      cache.head_size("tbl/seg-1.tombstone").should eq(6_i64)

      # Out-of-band mutations on backing are IMMEDIATELY visible (linearizable!)
      backing.put("_leases/compactor", "holder-2-longer".to_slice)
      backing.put("tbl/seg-1.tombstone", "del-v2-extra".to_slice)
      String.new(cache.get("_leases/compactor")).should eq("holder-2-longer")
      String.new(cache.get_if_exists("_leases/compactor").not_nil!).should eq("holder-2-longer")
      String.new(cache.get_range("_leases/compactor", 0_i64, 8_i64)).should eq("holder-2")
      cache.head_size("_leases/compactor").should eq(15_i64)
      String.new(cache.get("tbl/seg-1.tombstone")).should eq("del-v2-extra")
      cache.head_size("tbl/seg-1.tombstone").should eq(12_i64)
      cache.disk_used_bytes.should eq(0_i64)
      cache.memory_used_bytes.should eq(0_i64)

      # 2. metadata_ttl == Time::Span::ZERO bypasses latest.json and /watermark completely
      zero_ttl_cache = ObjectStore::CachingObjectStore.new(
        backing,
        metadata_ttl: Time::Span::ZERO,
        disk_cache_dir: disk_dir,
        max_disk_bytes: 1_i64 * 1024 * 1024,
      )
      String.new(zero_ttl_cache.get("tbl/_manifest/latest.json")).should eq(%({"v":1}))
      String.new(zero_ttl_cache.get("tbl/stream/watermark")).should eq("100")
      backing.put("tbl/_manifest/latest.json", %({"v":2}).to_slice)
      backing.put("tbl/stream/watermark", "200".to_slice)
      String.new(zero_ttl_cache.get("tbl/_manifest/latest.json")).should eq(%({"v":2}))
      String.new(zero_ttl_cache.get("tbl/stream/watermark")).should eq("200")
      zero_ttl_cache.memory_used_bytes.should eq(0_i64)
      zero_ttl_cache.disk_used_bytes.should eq(0_i64)

      # 3. Custom never_cache_matcher
      custom_cache = ObjectStore::CachingObjectStore.new(
        backing,
        metadata_ttl: 10.seconds,
        never_cache_matcher: ->(p : String) { p.starts_with?("custom/") },
      )
      String.new(custom_cache.get("custom/live.json")).should eq("live-1")
      backing.put("custom/live.json", "live-2".to_slice)
      String.new(custom_cache.get("custom/live.json")).should eq("live-2")
      custom_cache.memory_used_bytes.should eq(0_i64)
    ensure
      FileUtils.rm_rf(disk_dir)
    end
  end

  it "prevents write_disk vs invalidate/clear race via @mutation_epoch and handles huge Int64 get_range lengths" do
    disk_dir = File.tempname("querious_cache_epoch")
    begin
      backing = CacheCountingStore.new
      backing.put("obj/race.bin", "stale-v1-bytes".to_slice)
      backing.put("obj/large_len.bin", "0123456789ABCDEF".to_slice)

      # Hook backing store that invalidates the cache mid-read (simulating concurrent put/invalidate/clear)
      hook_cache : ObjectStore::CachingObjectStore? = nil
      invalidate_on_first = true
      racy_backing = RacyBackingStore.new(backing) do |path|
        if invalidate_on_first && path == "obj/race.bin"
          invalidate_on_first = false
          backing.put("obj/race.bin", "fresh-v2-bytes".to_slice)
          hook_cache.not_nil!.invalidate("obj/race.bin")
        end
      end

      cache = ObjectStore::CachingObjectStore.new(
        racy_backing,
        block_size: 8,
        max_memory_bytes: 64_i64 * 1024,
        max_object_cache_bytes: 4096_i64,
        disk_cache_dir: disk_dir,
        max_disk_bytes: 64_i64 * 1024,
      )
      hook_cache = cache

      # First get reads stale v1 while concurrent invalidate bumps @mutation_epoch:
      # stale v1 must NOT be registered in RAM or disk cache!
      String.new(cache.get("obj/race.bin")).should eq("stale-v1-bytes")
      cache.memory_used_bytes.should eq(0_i64)
      cache.disk_used_bytes.should eq(0_i64)
      Dir.glob(File.join(disk_dir, "**", "*")).any?(&.includes?(".tmp.")).should be_false

      # Subsequent read fetches fresh v2 cleanly
      String.new(cache.get("obj/race.bin")).should eq("fresh-v2-bytes")
      cache.disk_used_bytes.should eq(14_i64)

      # get_range with Int64::MAX and > Int32::MAX lengths never overflows
      String.new(cache.get_range("obj/large_len.bin", 0_i64, Int64::MAX)).should eq("0123456789ABCDEF")
      String.new(cache.get_range("obj/large_len.bin", 10_i64, Int64::MAX)).should eq("ABCDEF")
      String.new(cache.get_range("obj/large_len.bin", 2_i64, Int32::MAX.to_i64 + 5000_i64)).should eq("23456789ABCDEF")

      # Also test whole-object cached fast path with Int64::MAX length
      String.new(cache.get("obj/large_len.bin")).should eq("0123456789ABCDEF")
      String.new(cache.get_range("obj/large_len.bin", 12_i64, Int64::MAX)).should eq("CDEF")
    ensure
      FileUtils.rm_rf(disk_dir)
    end
  end

  it "deduplicates concurrent block misses with single-flight fetch and propagates errors to waiters" do
    backing = CacheCountingStore.new
    payload = Bytes.new(2048) { |i| ((i * 13 + 7) & 0xFF).to_u8 }
    backing.put("hot/block.parquet", payload)

    slow_backing = SlowBlockStore.new(backing, delay: 30.milliseconds)
    cache = ObjectStore::CachingObjectStore.new(
      slow_backing,
      block_size: 1024,
      max_memory_bytes: 64_i64 * 1024,
    )

    workers = 12
    results = Channel(Bytes | Exception).new(workers)
    {% if flag?(:execution_context) %}
      ctx = Fiber::ExecutionContext::Parallel.new("singleflight-spec", maximum: 4)
    {% end %}

    workers.times do
      work = -> do
        begin
          results.send(cache.get_range("hot/block.parquet", 100_i64, 500_i64))
        rescue ex
          results.send(ex)
        end
      end
      {% if flag?(:execution_context) %}
        ctx.spawn { work.call }
      {% else %}
        spawn { work.call }
      {% end %}
    end

    workers.times do
      res = results.receive
      raise res if res.is_a?(Exception)
      res.should eq(payload[100, 500])
    end

    # All 12 concurrent readers collapsed into EXACTLY 1 backing range fetch!
    backing.get_range_calls.should eq(1)

    # Error propagation wakes every single-flight waiter cleanly (no hang)
    err_ch = Channel(Exception?).new(4)
    4.times do
      spawn do
        begin
          cache.get_range("missing/block.parquet", 0_i64, 100_i64)
          err_ch.send(nil)
        rescue ex
          err_ch.send(ex)
        end
      end
    end
    4.times do
      err = err_ch.receive
      err.should_not be_nil
      err.should be_a(ObjectStore::NotFoundError)
    end
  end

  it "invalidates warm-start disk cache blocks before they are mapped and preserves FD caching after close" do
    disk_dir = File.tempname("querious_warm_inval")
    begin
      backing = CacheCountingStore.new
      v1 = Bytes.new(3072) { |i| (0x10 + (i // 1024)).to_u8 }
      v2 = Bytes.new(3072) { |i| (0x90 + (i // 1024)).to_u8 }
      backing.put("seg/warm.parquet", v1)

      cache1 = ObjectStore::CachingObjectStore.new(
        backing,
        block_size: 1024,
        max_memory_bytes: 64_i64 * 1024,
        disk_cache_dir: disk_dir,
        max_disk_bytes: 64_i64 * 1024,
      )
      cache1.get_range("seg/warm.parquet", 0_i64, 3072_i64).should eq(v1)
      cache1.disk_used_bytes.should eq(3072_i64)
      cache1.close

      # Warm-start fresh instance (blocks on disk are unmapped in @disk_by_path)
      cache2 = ObjectStore::CachingObjectStore.new(
        backing,
        block_size: 1024,
        max_memory_bytes: 1024_i64,
        disk_cache_dir: disk_dir,
        max_disk_bytes: 64_i64 * 1024,
      )
      cache2.disk_used_bytes.should eq(3072_i64)

      # Overwrite via put() before any block is mapped -> must invalidate ALL warm-start blocks!
      cache2.put("seg/warm.parquet", v2)
      cache2.disk_used_bytes.should eq(0_i64)

      # Reading must return fresh v2, not stale warm-start v1
      cache2.get_range("seg/warm.parquet", 0_i64, 3072_i64).should eq(v2)
      cache2.disk_used_bytes.should eq(3072_i64)

      # close() closes open FDs without permanently disabling FD caching
      cache2.get_range("seg/warm.parquet", 0_i64, 1024_i64).should eq(v2[0, 1024])
      cache2.open_fd_count.should be >= 1
      cache2.close
      cache2.open_fd_count.should eq(0)

      # Force disk hit again after close() -> FD should be re-cached!
      cache2.get_range("seg/warm.parquet", 1024_i64, 1024_i64).should eq(v2[1024, 1024])
      cache2.get_range("seg/warm.parquet", 0_i64, 1024_i64).should eq(v2[0, 1024])
      cache2.open_fd_count.should be >= 1
      cache2.close
    ensure
      FileUtils.rm_rf(disk_dir)
    end
  end

  it "verifies existence on get_range with length <= 0" do
    backing = CacheCountingStore.new
    backing.put("exists.bin", "hello".to_slice)
    cache = ObjectStore::CachingObjectStore.new(backing)

    cache.get_range("exists.bin", 0_i64, 0_i64).should eq(Bytes.empty)
    cache.get_range("exists.bin", 0_i64, -5_i64).should eq(Bytes.empty)
    expect_raises(ObjectStore::NotFoundError) do
      cache.get_range("missing.bin", 0_i64, 0_i64)
    end
    expect_raises(ObjectStore::NotFoundError) do
      cache.get_range("missing.bin", 0_i64, -1_i64)
    end
  end
end

private class RacyBackingStore
  include ObjectStore

  def initialize(@inner : CacheCountingStore, &@on_get : String -> Nil)
  end

  def get(path : String) : Bytes
    data = @inner.get(path)
    @on_get.call(path)
    data
  end

  def get_if_exists(path : String) : Bytes?
    @inner.get_if_exists(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    @inner.get_range(path, offset, length)
  end

  def head_size(path : String) : Int64
    @inner.head_size(path)
  end

  def put(path : String, data : Bytes) : Nil
    @inner.put(path, data)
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

private class SlowBlockStore
  include ObjectStore

  def initialize(@inner : CacheCountingStore, @delay : Time::Span)
  end

  def get(path : String) : Bytes
    @inner.get(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    sleep @delay
    @inner.get_range(path, offset, length)
  end

  def head_size(path : String) : Int64
    @inner.head_size(path)
  end

  def put(path : String, data : Bytes) : Nil
    @inner.put(path, data)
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
