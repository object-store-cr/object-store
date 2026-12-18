# querious-object-store

Pluggable object storage abstraction and URI registry for Querious—the Crystal counterpart to Rust's `object_store` crate used by Apache DataFusion, Delta Lake, and Iceberg. Provides a uniform `ObjectStore` interface over in-memory, local filesystem, HTTP Range, and caching storage backends.

## Features

- **Uniform `ObjectStore` interface:** Supports `get`, `get_if_exists`, `get_opts`, `get_range`, `put`, `put_if_absent`, `put_opts` (`PutMode::Overwrite` / `Create` / `Update`), `head`, `list`, `delete`, `delete_many`, and `MultipartUpload`.
- **Built-in backends:** `MemoryObjectStore` (in-memory with ETag/versioning), `LocalObjectStore` (atomic local filesystem I/O with streaming multipart temp files), and `HttpObjectStore` (HTTP/HTTPS with `Range` byte-range reads and connection reuse).
- **Transparent caching & range I/O:** `CachingObjectStore` for read-through caching and `RangeReadIO` adapting random-access byte ranges into Crystal's `IO` interface for Parquet, Vortex, and Arrow IPC readers.
- **Scheme-based URI routing:** `ObjectStoreRegistry` resolves `file://`, `mem://`, `http://`, `https://`, and custom schemes (such as `s3://` from `querious-s3`) into `{ObjectStore, path}` pairs.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-object-store:
    github: querious-cr/object-store
    branch: main
```

**Native prerequisites:** `libssl-dev` is required by Crystal's standard `openssl` library for HTTPS in `HttpObjectStore`.

## Quick Example

```crystal
require "querious-object-store"

registry = Querious::IOStore::ObjectStoreRegistry.new
store, path = registry.resolve("mem://events/batch-001.bin")

store.put(path, "hello querious".to_slice)
slice = store.get_range(path, offset: 6_i64, length: 8_i64)
puts String.new(slice) # => "querious"
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
