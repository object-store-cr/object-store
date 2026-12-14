require "spec"
require "../src/querious-object-store"

def with_checked_pool(limit_bytes : Int64? = nil, &block : Querious::Columnar::MemoryPool ->)
  pool = Querious::Columnar::MemoryPool.new(limit_bytes: limit_bytes)
  begin
    yield pool
    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  ensure
    pool.trim_cache
  end
end
