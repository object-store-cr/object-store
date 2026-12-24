require "sync"
require "./store"
require "./memory_store"
require "./local_store"

module ObjectStore
  # Thread-safe URI scheme router mapping URI schemes to `ObjectStore`
  # instances.
  #
  # By default, `ObjectStoreRegistry.new` pre-registers:
  # - `"file"` -> `LocalObjectStore.new`
  # - `"mem"` -> `MemoryObjectStore.new`
  #
  # Additional schemes such as `"http"`, `"https"`, `"s3"`, `"gs"`, `"az"`, or
  # `"abfs"` (or custom local/caching stores) are registered via `#register`.
  # Bare paths without a `"://"` scheme default to the `"file"` store.
  #
  # ```
  # registry = ObjectStore::Registry.new
  #
  # # Pre-registered schemes work immediately:
  # mem_store, mem_path = registry.resolve("mem://events/batch-001.bin")
  # mem_store.put(mem_path, "payload".to_slice)
  #
  # # Register HTTP or cloud backends explicitly:
  # registry.register("https", ObjectStore::HttpObjectStore.new("https://cdn.example.com"))
  # http_store, http_path = registry.resolve("https://datasets/2026/sample.bin")
  # ```
  class ObjectStoreRegistry
    @lock = Sync::RWLock.new
    @stores = {} of String => ObjectStore

    # Creates a new registry pre-populated with `"file"` (`LocalObjectStore`)
    # and `"mem"` (`MemoryObjectStore`).
    def initialize
      @stores["file"] = LocalObjectStore.new
      @stores["mem"] = MemoryObjectStore.new
    end

    # Registers (or replaces) *store* for *scheme* (matched case-insensitively,
    # without `"://"`).
    #
    # ```
    # registry = ObjectStore::Registry.new
    # registry.register("file", ObjectStore::LocalObjectStore.new("/var/data"))
    # registry.register("https", ObjectStore::HttpObjectStore.new("https://example.com"))
    # ```
    def register(scheme : String, store : ObjectStore) : Nil
      @lock.write do
        @stores[scheme.downcase] = store
      end
    end

    # Resolves *uri* into a `{ObjectStore, path}` tuple.
    #
    # - If *uri* contains `"://"`, splits on the first `"://"`, looks up the
    #   lowercased scheme, and returns `{store, path_after_scheme}`. Raises
    #   `ObjectStore::Error` if no store is registered for that scheme.
    # - If *uri* has no `"://"`, returns `{file_store, uri}`.
    def resolve(uri : String) : {ObjectStore, String}
      if idx = uri.index("://")
        scheme = uri[0...idx].downcase
        path = uri[(idx + 3)..]
        store = @lock.read { @stores[scheme]? }
        store ||= raise Error.new("No ObjectStore registered for scheme #{scheme.inspect}")
        {store, path}
      else
        store = @lock.read { @stores["file"] }
        {store, uri}
      end
    end
  end

  # Short alias for `ObjectStoreRegistry`.
  alias Registry = ObjectStoreRegistry
end
