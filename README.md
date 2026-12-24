# object-store

Standalone, zero-dependency pluggable object storage abstraction and URI registry for Crystal—the Crystal counterpart to Rust's `object_store` crate.

Provides a uniform `ObjectStore` interface over in-memory, local filesystem, HTTP Range, and two-tier (RAM + local disk) caching storage backends, along with companion cloud drivers for AWS S3 / S3-compatible services, Google Cloud Storage, and Azure Blob / ADLS Gen2.

## Features

- **Uniform `ObjectStore` interface:** `get`, `get_if_exists`, `get_opts`, `get_range`, `get_ranges` (with gap coalescing), `put`, `put_if_absent`, `put_opts` (`PutMode::Overwrite`, `PutMode::Create`, `PutMode.update(e_tag)`), `head`, `head_size`, `list`, `list_with_delimiter`, `copy`, `copy_if_not_exists`, `rename`, `delete`, `delete_many`, `open_read`, `open_read_io`, `open_write`, and `put_multipart`.
- **Built-in backends:**
  - `ObjectStore::MemoryObjectStore` (`ObjectStore::Memory`) — thread-safe in-memory store with ETag/version generation and copy-on-read/write isolation.
  - `ObjectStore::LocalObjectStore` (`ObjectStore::Local`) — crash-safe local filesystem store with atomic temp+rename writes, optional `fsync` durability, path-traversal protection, optional Unix `mmap` LRU cache (`with_mapped_slice` / `with_mapped_range` / `MmapReadIO`), and optional `-Dexecution_context` isolated I/O worker pool.
  - `ObjectStore::HttpObjectStore` (`ObjectStore::Http`) — hardened HTTP/HTTPS store with per-origin keep-alive connection pooling, HTTP `Range` reads (`206` with `200` fallback), automatic redirects (stripping credentials cross-origin), and jittered exponential-backoff retries.
  - `ObjectStore::CachingObjectStore` (`ObjectStore::Caching`) — transparent two-tier RAM + local disk LRU caching wrapper with TTL for mutable metadata, customizable path matchers, single-flight miss deduplication, and write-through invalidation.
- **Streaming random-access & multipart I/O:** `ObjectStore::RangeReadIO` adapts byte-range reads into Crystal's seekable `IO` interface, and `ObjectStore::MultipartWriteIO` adapts `ObjectStore#put_multipart` into a buffered writable `IO`.
- **Reusable HTTP transport primitives:** `ObjectStore::HttpConnectionPool` and `ObjectStore::HttpTransport` power pooled keep-alive requests and retry/backoff logic for companion cloud shards and custom drivers.
- **Scheme-based URI routing:** `ObjectStore::Registry` (`ObjectStore::ObjectStoreRegistry`) pre-registers `file://` and `mem://` and lets you register `http://`, `https://`, and cloud schemes (`s3://`, `gs://`, `az://`, `abfs://`) into `{ObjectStore, path}` pairs.

## Companion Cloud Backends

| Backend | Shard | Typical Schemes |
| --- | --- | --- |
| AWS S3, Cloudflare R2, MinIO, LocalStack | [`object-store-s3`](https://github.com/object-store-cr/object-store-s3) | `s3://` |
| Google Cloud Storage | [`object-store-gcs`](https://github.com/object-store-cr/object-store-gcs) | `gs://` |
| Azure Blob Storage & ADLS Gen2 | [`object-store-azure`](https://github.com/object-store-cr/object-store-azure) | `az://`, `abfs://` |

## Installation

Add `object-store` to your application's `shard.yml` (requires Crystal `>= 1.22.0`):

```yaml
dependencies:
  object-store:
    github: object-store-cr/object-store
    version: ~> 1.0.0
```

Then run `shards install`.

**Native prerequisites:** OpenSSL (`libssl` / `libcrypto`, e.g. `libssl-dev` on Debian/Ubuntu) is required by Crystal's standard `openssl` library for HTTPS in `HttpObjectStore` and `HttpConnectionPool`.

## Quick Start

```crystal
require "object-store"

registry = ObjectStore::Registry.new
store, path = registry.resolve("mem://events/batch-001.bin")

store.put(path, "hello object-store".to_slice)
slice = store.get_range(path, offset: 6_i64, length: 12_i64)
puts String.new(slice) # => "object-store"
```

## URI Registry (`ObjectStore::Registry`)

`ObjectStore::Registry.new` pre-registers two local schemes out of the box:

- `file://` -> `ObjectStore::LocalObjectStore.new`
- `mem://` -> `ObjectStore::MemoryObjectStore.new`

Bare paths without a `"://"` scheme also resolve to the `"file"` store.

Remote and cloud schemes (`http://`, `https://`, `s3://`, `gs://`, `az://`, `abfs://`, or custom schemes) are **not** pre-registered—register them explicitly via `registry.register(scheme, store)`:

```crystal
require "object-store"

registry = ObjectStore::Registry.new

# Replace default "file" with a rooted LocalObjectStore
registry.register("file", ObjectStore::LocalObjectStore.new("/var/lib/myapp/data"))

# Register HTTP / HTTPS backends explicitly
http = ObjectStore::HttpObjectStore.new("https://cdn.example.com")
registry.register("https", http)

# Register cloud backends from companion shards (e.g., object-store-s3 / -gcs / -azure)
# registry.register("s3", s3_store)
# registry.register("gs", gcs_store)
# registry.register("az", azure_store)
# registry.register("abfs", azure_store)

store, path = registry.resolve("https://datasets/2026/sample.bin")
bytes = store.get_range(path, offset: 0_i64, length: 4096_i64)
```

Resolving an unregistered scheme raises `ObjectStore::Error`.

## Backends & Configuration

### `MemoryObjectStore` (`ObjectStore::Memory`)

Thread-safe in-memory store backed by `Sync::RWLock`. Ideal for tests, ephemeral staging, and `mem://` URIs. Every write assigns an incremental `ObjectMeta#version` and ETag (`"<generation>-<size>"`), and all reads/writes defensively copy byte buffers.

```crystal
store = ObjectStore::MemoryObjectStore.new

# Create only if absent
meta = store.put_opts("state/cursor.json", %({"offset":0}).to_slice, mode: ObjectStore::PutMode::Create)

# Compare-and-swap update using the previous ETag
updated = store.put_opts(
  "state/cursor.json",
  %({"offset":100}).to_slice,
  mode: ObjectStore::PutMode.update(meta.e_tag.not_nil!),
)

# Conditional read (raises ObjectStore::NotModifiedError if unchanged)
begin
  store.get_opts("state/cursor.json", ObjectStore::GetOptions.new(if_none_match: updated.e_tag))
rescue ObjectStore::NotModifiedError
  # Local copy is up to date
end
```

### `LocalObjectStore` (`ObjectStore::Local`)

Crash-safe local filesystem store with atomic temp+rename writes, hard-link `put_if_absent` (with `O_CREAT | O_EXCL` fallback), path-traversal protection when `root:` is set, optional `mmap` LRU caching, and an optional isolated I/O worker pool.

```crystal
store = ObjectStore::LocalObjectStore.new(
  root: "/var/data/objects",
  durable: true,              # fsync written temp files + parent directories (default: true)
  io_workers: 4,              # isolated I/O threads when compiled with -Dexecution_context (default: 0)
  io_queue_capacity: 64,      # bounded job queue capacity for io_workers (default: 64)
  use_mmap: true,             # enable Unix PROT_READ | MAP_PRIVATE LRU cache (default: false)
  max_mmap_entries: 128,      # max cached file mappings (default: 128)
  min_mmap_size: 4096_i64,    # minimum file size eligible for mmap caching (default: 4096)
)

begin
  store.put("blobs/chunk-001.bin", Bytes.new(16_384, 7_u8))

  # Zero-copy read of the entire mapped file (holds an internal ref-count for the block)
  total = store.with_mapped_slice("blobs/chunk-001.bin") do |slice|
    slice.size
  end

  # Zero-copy read of a byte subrange
  header = store.with_mapped_range("blobs/chunk-001.bin", offset: 0_i64, length: 64_i64) do |slice|
    slice.dup
  end

  # Inspect mmap cache counters
  puts "mmap hits=#{store.mmap_hit_count} misses=#{store.mmap_miss_count} cached=#{store.mmap_cache_size}"
ensure
  # Releases cached mmap mappings and shuts down io_workers cleanly
  store.close
end
```

**Notes:**
- Set `durable: false` to skip `fsync` calls for scratch or ephemeral storage.
- `io_workers:` takes effect when compiled with `-Dexecution_context` (`store.io_pool_active?` reports whether the worker pool is active).
- Slices yielded by `with_mapped_slice` / `with_mapped_range` point directly into read-only mapped memory and must not be retained past the end of the block.
- When `use_mmap: true` on Unix, `open_read` / `open_read_io` returns a seekable `LocalObjectStore::MmapReadIO` (supporting zero-copy `#slice_at`).

### `HttpObjectStore` (`ObjectStore::Http`)

HTTP/HTTPS store with per-origin keep-alive connection pooling, automatic redirect following (`301`/`302`/`303`/`307`/`308` with cross-origin credential header stripping), exponential backoff with jitter retries on `408`/`429`/`5xx` (honoring `Retry-After`) and transient socket/TLS errors, and efficient `Range` reads.

```crystal
headers = HTTP::Headers{"Authorization" => "Bearer #{ENV["API_TOKEN"]}"}

store = ObjectStore::HttpObjectStore.new(
  base_url: "https://storage.example.com/bucket",
  default_headers: headers,
  max_retries: 3,              # retry attempts on 408/429/5xx & socket errors (default: 3)
  base_backoff_ms: 50,         # initial exponential backoff in ms (default: 50)
  max_backoff_ms: 5_000_i64,   # max backoff / Retry-After cap in ms (default: 5_000)
  connect_timeout: 10.seconds, # TCP connect timeout (default: 10.seconds)
  read_timeout: 30.seconds,    # socket read timeout (default: 30.seconds)
  write_timeout: 30.seconds,   # socket write timeout (default: 30.seconds)
  max_redirects: 5,            # max redirects followed per request (default: 5)
  max_pool_size: 16,           # max idle keep-alive connections per origin (default: 16)
)

begin
  meta = store.head("reports/2026.bin")
  slice = store.get_range("reports/2026.bin", offset: 0_i64, length: 1024_i64)
  slices = store.get_ranges("reports/2026.bin", [{0_i64, 256_i64}, {1024_i64, 256_i64}])
ensure
  store.close
end
```

For custom HTTP-based storage drivers, `ObjectStore::HttpConnectionPool` and `ObjectStore::HttpTransport` expose reusable single-origin pooling with bounded active concurrency (`max_active_connections:`), idle connection TTL (`idle_timeout:`), `exec_pooled`, `retryable_status?`, `parse_retry_after`, `compute_backoff`, `read_body_bytes`, and `read_body_string`.

### `CachingObjectStore` (`ObjectStore::Caching`)

Thread-safe two-tier caching wrapper (RAM LRU + optional local disk LRU) designed to wrap any `ObjectStore` (such as `HttpObjectStore`, S3, GCS, or Azure).

It caches:
1. **`head` and `head_size` metadata** in bounded LRU caches (`max_head_entries:`).
2. **Whole small objects** (`get` / `get_if_exists` up to `max_object_cache_bytes:`) with TTL support for mutable paths and permanent caching for immutable paths.
3. **Aligned byte ranges** (`get_range` divided into `block_size:` chunks) in RAM and optionally on local disk (`disk_cache_dir:`) with SHA-256 keying, warm-start recovery across restarts, bounded open file descriptor caching (`max_open_disk_fds:`), and single-flight deduplication for concurrent misses.

```crystal
remote = ObjectStore::HttpObjectStore.new("https://datasets.example.com")

store = ObjectStore::CachingObjectStore.new(
  inner: remote,
  max_memory_bytes: 256_i64 * 1024 * 1024,          # 256 MiB RAM LRU (default)
  max_object_cache_bytes: 4_i64 * 1024 * 1024,      # cache whole objects <= 4 MiB (default)
  block_size: 256 * 1024,                           # 256 KiB aligned range blocks (default)
  disk_cache_dir: "/var/cache/object-store",        # nil disables disk tier (default: nil)
  max_disk_bytes: 4_i64 * 1024 * 1024 * 1024,       # 4 GiB disk LRU (default)
  max_head_entries: 16_384,                         # head / head_size LRU limit (default)
  metadata_ttl: 2.seconds,                          # TTL for mutable paths (default: 2.seconds)
  mutable_path_matcher: ->(path : String) {
    path.ends_with?("/latest.json") || path.ends_with?(".manifest")
  },
  never_cache_matcher: ->(path : String) {
    path.starts_with?("_locks/") || path.ends_with?(".lease")
  },
  copy_on_read: true,                               # copy slices out of RAM cache (default: true)
  max_open_disk_fds: 128,                           # cached open FDs for disk pread (default: 128)
)

begin
  data = store.get_range("archives/2026/part-000.bin", offset: 0_i64, length: 65_536_i64)

  puts "hits=#{store.cache_hits} misses=#{store.cache_misses} disk_hits=#{store.disk_hits} evictions=#{store.evictions}"
  puts "ram=#{store.memory_used_bytes}B disk=#{store.disk_used_bytes}B"

  # Manual invalidation (writes/deletes through `store` invalidate automatically)
  store.invalidate("archives/2026/part-000.bin")
ensure
  # Closes cached disk file descriptors while preserving on-disk files for warm restarts
  store.close
  remote.close
end
```

**Default path matching behavior:**
- When `mutable_path_matcher:` is omitted, paths matching `latest.json`, `*/latest.json`, `watermark`, `watermark.*`, `*/watermark*`, `_locks/*`, `_leases/*`, `*.lock`, `*.lease`, and `*.tombstone*` are treated as mutable (cached in RAM only for `metadata_ttl:`, never persisted to the disk tier).
- When `never_cache_matcher:` is omitted, `_leases/*`, `_locks/*`, `*.lease`, `*.lock`, and `*.tombstone*` bypass caching completely. Setting `metadata_ttl: Time::Span::ZERO` also disables caching for all mutable paths.

## Streaming I/O

### Streaming Uploads (`put_multipart` & `MultipartWriteIO`)

Use `ObjectStore#put_multipart` to stream large objects without buffering everything up front. The block form automatically calls `complete` on normal exit and `abort` on exception. Wrap the `MultipartUpload` in `ObjectStore::MultipartWriteIO` when you want a standard Crystal writable `IO`:

```crystal
store = ObjectStore::LocalObjectStore.new("/tmp/my-store")

# Direct part-by-part upload
store.put_multipart("exports/batch.bin") do |upload|
  upload.put_part("chunk-1-".to_slice)
  upload.put_part("chunk-2".to_slice)
end

# Standard Crystal IO interface via MultipartWriteIO
store.put_multipart("exports/events.ndjson") do |upload|
  io = ObjectStore::MultipartWriteIO.new(upload, chunk_size: 64 * 1024)
  begin
    1000.times do |i|
      io << %({"seq":#{i}}\n)
    end
    io.flush # Always flush buffered bytes before upload.complete runs
  ensure
    io.close
  end
end
```

### Random-Access Reads (`open_read` & `RangeReadIO`)

`ObjectStore#open_read` yields a seekable read-only `IO` and closes it automatically. Remote and caching stores (`HttpObjectStore`, `CachingObjectStore`, and cloud drivers) return an `ObjectStore::RangeReadIO` that translates seeks and reads into block-aligned `get_range` calls with a per-reader LRU cache:

```crystal
# Convenience block helper (works on any ObjectStore)
store.open_read("archives/data.bin") do |io|
  io.seek(-16, IO::Seek::End)
  footer = Bytes.new(16)
  io.read_fully(footer)
end

# Direct RangeReadIO construction with custom chunk size and per-reader LRU cache
io = ObjectStore::RangeReadIO.new(
  store: store,
  path: "archives/data.bin",
  chunk_size: 256 * 1024, # default: 256 KiB
  max_cached_chunks: 16,  # default: 16 (4 MiB)
)
begin
  io.seek(4096, IO::Seek::Set)
  buf = Bytes.new(128)
  io.read_fully(buf)
  puts "range_fetches=#{io.range_fetch_count} cache_hits=#{io.cache_hit_count}"
ensure
  io.close
end
```

## Error Handling

All store errors inherit from `ObjectStore::Error`:

- `ObjectStore::NotFoundError` — object does not exist (`get`, `get_range`, `head`, `head_size`, `copy`, `rename`, etc.).
- `ObjectStore::PreconditionFailedError` — conditional write (`PutMode::Create`, `PutMode.update`, `copy_if_not_exists`) or `If-Match` read failed.
- `ObjectStore::NotModifiedError` — conditional `get_opts` matched `If-None-Match` (HTTP `304`).
- `ObjectStore::Error` — base error for transport failures, unexpected HTTP status codes, or unregistered URI schemes.

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT — see [LICENSE](LICENSE).
