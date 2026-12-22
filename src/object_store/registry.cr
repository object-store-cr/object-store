require "sync"
require "./store"
require "./memory_store"
require "./local_store"

module ObjectStore
  # Thread-safe URI scheme router (`file://`, `mem://`, custom `s3://`, etc.)
  # mapping schemes to `ObjectStore` instances.
  class ObjectStoreRegistry
    @lock = Sync::RWLock.new
    @stores = {} of String => ObjectStore

    def initialize
      @stores["file"] = LocalObjectStore.new
      @stores["mem"] = MemoryObjectStore.new
    end

    def register(scheme : String, store : ObjectStore) : Nil
      @lock.write do
        @stores[scheme.downcase] = store
      end
    end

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

  alias Registry = ObjectStoreRegistry
end
