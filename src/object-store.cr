# Entry point for the `object-store` shard.
#
# Requiring `"object-store"` loads the core `ObjectStore` interface, built-in
# storage backends (`MemoryObjectStore`, `LocalObjectStore`, `HttpObjectStore`),
# the two-tier `CachingObjectStore` wrapper, streaming I/O adapters
# (`RangeReadIO`, `MultipartWriteIO`), HTTP connection pooling helpers
# (`HttpConnectionPool`, `HttpTransport`), and the `ObjectStore::Registry` URI
# router.
require "./object_store/store"
require "./object_store/multipart"
require "./object_store/range_read_io"
require "./object_store/memory_store"
require "./object_store/local_store"
require "./object_store/registry"
require "./object_store/http_transport"
require "./object_store/http_store"
require "./object_store/caching_store"
