require "json"
require "file_utils"
require "../src/querious-object-store"

struct BenchResult
  include JSON::Serializable

  getter name : String
  getter iterations : Int32
  getter min_ms : Float64
  getter median_ms : Float64
  getter p95_ms : Float64
  getter ops_per_sec : Float64
  getter items_per_sec : Float64
  getter unit : String

  def initialize(
    @name : String,
    @iterations : Int32,
    @min_ms : Float64,
    @median_ms : Float64,
    @p95_ms : Float64,
    @ops_per_sec : Float64,
    @items_per_sec : Float64,
    @unit : String,
  )
  end
end

struct BenchReport
  include JSON::Serializable

  getter shard : String
  getter benchmarks : Array(BenchResult)

  def initialize(@shard : String, @benchmarks : Array(BenchResult))
  end
end

def run_bench(
  name : String,
  items_per_iter : Int64,
  unit : String,
  warmup : Int32 = 2,
  iterations : Int32 = 10,
  &
) : BenchResult
  warmup.times { yield }

  samples = Array(Float64).new(iterations)
  iterations.times do
    t0 = Time.instant
    yield
    samples << (Time.instant - t0).total_milliseconds
  end

  samples.sort!
  min_ms = samples.first
  median_ms = if samples.size.odd?
                samples[samples.size // 2]
              else
                (samples[samples.size // 2 - 1] + samples[samples.size // 2]) / 2.0
              end
  p95_idx = Math.min(samples.size - 1, ((samples.size - 1) * 0.95).ceil.to_i)
  p95_ms = samples[p95_idx]

  safe_median = median_ms > 0.0 ? median_ms : 1e-6
  ops_per_sec = 1000.0 / safe_median
  items_per_sec = items_per_iter.to_f64 * ops_per_sec

  BenchResult.new(
    name: name,
    iterations: iterations,
    min_ms: min_ms.round(3),
    median_ms: median_ms.round(3),
    p95_ms: p95_ms.round(3),
    ops_per_sec: ops_per_sec.round(1),
    items_per_sec: items_per_sec.round(1),
    unit: unit,
  )
end

def emit_report(report : BenchReport, json_mode : Bool) : Nil
  if json_mode
    puts report.to_json
  else
    puts "Benchmark Report: #{report.shard}"
    puts sprintf("%-36s %6s %10s %10s %10s %12s %16s %s",
      "Name", "Iters", "Min(ms)", "Med(ms)", "P95(ms)", "Ops/s", "Throughput", "Unit")
    puts "-" * 116
    report.benchmarks.each do |b|
      puts sprintf("%-36s %6d %10.3f %10.3f %10.3f %12.1f %16.1f %s",
        b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.ops_per_sec, b.items_per_sec, b.unit)
    end
  end
end

json_mode = ARGV.includes?("--json")
results = [] of BenchResult
sink = 0_i64

# --- 1. caching_store_ram_hit_10k ---
begin
  backing = Querious::IOStore::MemoryObjectStore.new
  payload_1mb = Bytes.new(1024 * 1024) { |i| ((i * 31 + 7) & 0xFF).to_u8 }
  backing.put("warehouse/part-0001.parquet", payload_1mb)

  ram_cache = Querious::IOStore::CachingObjectStore.new(
    backing,
    block_size: 4096,
    max_memory_bytes: 4_i64 * 1024 * 1024,
  )

  # Pre-warm all 256 blocks into the RAM tier
  256.times do |blk|
    ram_cache.get_range("warehouse/part-0001.parquet", blk.to_i64 * 4096_i64, 4096_i64)
  end

  offsets = Array(Int64).new(10_000) { |i| ((i * 397) % (1024 * 1024 - 1024)).to_i64 }

  results << run_bench("caching_store_ram_hit_10k", 10_000_i64, "ops/s", warmup: 2, iterations: 12) do
    acc = 0_i64
    offsets.each do |off|
      slice = ram_cache.get_range("warehouse/part-0001.parquet", off, 1024_i64)
      acc += slice[0].to_i64 + slice.size.to_i64
    end
    sink &+= acc
  end
  raise "Expected RAM cache hits" unless ram_cache.cache_hits > 0_i64
end

# --- 2. caching_store_disk_hit_1k ---
disk_dir = File.tempname("querious_objstore_bench_nvme")
begin
  backing = Querious::IOStore::MemoryObjectStore.new
  num_blocks = 64
  block_size = 4096
  payload_256k = Bytes.new(num_blocks * block_size) { |i| ((i * 19 + 3) & 0xFF).to_u8 }
  backing.put("warehouse/cold-seg.vortex", payload_256k)

  # RAM holds only 1 block (4 KiB), NVMe disk tier holds all 64 blocks (256 KiB)
  disk_cache = Querious::IOStore::CachingObjectStore.new(
    backing,
    block_size: block_size,
    max_memory_bytes: block_size.to_i64,
    disk_cache_dir: disk_dir,
    max_disk_bytes: 4_i64 * 1024 * 1024,
  )

  # Populate all 64 blocks into the NVMe disk cache
  num_blocks.times do |blk|
    disk_cache.get_range("warehouse/cold-seg.vortex", blk.to_i64 * block_size.to_i64, block_size.to_i64)
  end

  # Stride by 7 (coprime to 64) so every read misses the 1-block RAM tier and hits NVMe disk
  disk_offsets = Array(Int64).new(1_000) { |i| (((i * 7) % num_blocks).to_i64) * block_size.to_i64 }

  results << run_bench("caching_store_disk_hit_1k", 1_000_i64, "ops/s", warmup: 2, iterations: 10) do
    acc = 0_i64
    disk_offsets.each do |off|
      slice = disk_cache.get_range("warehouse/cold-seg.vortex", off, 1024_i64)
      acc += slice[0].to_i64 + slice.size.to_i64
    end
    sink &+= acc
  end
  raise "Expected NVMe disk cache hits" unless disk_cache.disk_hits >= 1_000_i64
ensure
  FileUtils.rm_rf(disk_dir) if Dir.exists?(disk_dir)
end

# --- 3. range_read_io_sequential_4mb ---
begin
  size_4mb = 4 * 1024 * 1024
  backing = Querious::IOStore::MemoryObjectStore.new
  payload_4mb = Bytes.new(size_4mb) { |i| ((i * 29 + 11) & 0xFF).to_u8 }
  backing.put("warehouse/large-4mb.parquet", payload_4mb)

  buf = Bytes.new(16 * 1024)

  results << run_bench("range_read_io_sequential_4mb", size_4mb.to_i64, "bytes/s", warmup: 2, iterations: 15) do
    io = Querious::IOStore::RangeReadIO.new(
      backing,
      "warehouse/large-4mb.parquet",
      chunk_size: 64 * 1024,
      max_cached_chunks: 4,
    )
    total_read = 0_i64
    begin
      loop do
        n = io.read(buf)
        break if n == 0
        total_read += n.to_i64
      end
    ensure
      io.close
    end
    raise "Short sequential read: #{total_read}" unless total_read == size_4mb.to_i64
    sink &+= total_read
  end
end

raise "Unexpected sink" if sink == -1_i64
emit_report(BenchReport.new("querious-object-store", results), json_mode)
