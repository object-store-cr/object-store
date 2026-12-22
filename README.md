# object-store

Standalone, zero-dependency pluggable object storage abstraction and URI registry for Crystal—the Crystal counterpart to Rust's `object_store` crate. Provides a uniform `ObjectStore` interface over in-memory, local filesystem, HTTP Range, and two-tier (RAM + NVMe disk) caching storage backends, with companion drivers for AWS S3 (`object-store-s3`), Google Cloud Storage (`object-store-gcs`), and Azure Blob / ADLS Gen2 (`object-store-azure`).

## Features

- **Uniform `ObjectStore` interface:** Supports `get`, `get_if_exists`, `get_opts`, `get_range`, `get_ranges`, `put`, `put_if_absent`, `put_opts` (`PutMode::Overwrite` / `Create` / `Update`), `head`, `list`, `list_with_delimiter`, `copy`, `rename`, `delete`, `delete_many`, and `MultipartUpload`.
- **Built-in backends:** `ObjectStore::Memory` (`MemoryObjectStore`), `ObjectStore::Local` (`LocalObjectStore`), and `ObjectStore::Http` (`HttpObjectStore` with HTTP `Range` reads, redirects, retries, and connection pooling).
- **Transparent caching & range I/O:** `ObjectStore::Caching` (`CachingObjectStore`) for two-tier RAM + local disk caching and `ObjectStore::RangeReadIO` adapting random-access byte ranges into Crystal's `IO` interface.
- **Scheme-based URI routing:** `ObjectStore::Registry` (`ObjectStoreRegistry`) resolves `file://`, `mem://`, `http://`, `https://`, and cloud schemes (`s3://`, `gs://`, `az://`, `abfs://`) into `{ObjectStore, path}` pairs.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  object-store:
    github: object-store-cr/object-store
    branch: main
```

**Native prerequisites:** `libssl-dev` is required by Crystal's standard `openssl` library for HTTPS in `HttpObjectStore`.

## Quick Example

```crystal
require "object-store"

registry = ObjectStore::Registry.new
store, path = registry.resolve("mem://events/batch-001.bin")

store.put(path, "hello object-store".to_slice)
slice = store.get_range(path, offset: 6_i64, length: 12_i64)
puts String.new(slice) # => "object-store"
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
