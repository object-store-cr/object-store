require "sync"
require "./store"

module ObjectStore
  # Thread-safe in-memory `ObjectStore` implementation (also aliased as
  # `ObjectStore::Memory` and `ObjectStore::InMemoryObjectStore`).
  #
  # Ideal for unit tests, ephemeral staging, and `mem://` URIs. All reads and
  # writes copy byte slices so callers cannot mutate stored state, and every
  # write assigns a monotonically increasing `ObjectMeta#version` and ETag
  # (`"<generation>-<size>"`) supporting atomic `#put_if_absent`, `#put_opts`,
  # and `#get_opts`.
  #
  # ```
  # store = ObjectStore::MemoryObjectStore.new
  #
  # meta = store.put_opts("items/a.txt", "v1".to_slice, mode: ObjectStore::PutMode::Create)
  # store.put_opts("items/a.txt", "v2".to_slice, mode: ObjectStore::PutMode.update(meta.e_tag.not_nil!))
  #
  # String.new(store.get("items/a.txt")) # => "v2"
  # ```
  class MemoryObjectStore
    include ObjectStore

    # :nodoc:
    private struct StoredObject
      getter data : Bytes
      getter last_modified : Time
      getter e_tag : String
      getter version : String

      def initialize(@data : Bytes, @last_modified : Time, @e_tag : String, @version : String)
      end

      def to_meta(path : String) : ObjectMeta
        ObjectMeta.new(
          path: path,
          size: @data.size.to_i64,
          last_modified: @last_modified,
          e_tag: @e_tag,
          version: @version,
        )
      end
    end

    @lock = Sync::RWLock.new
    @objects = {} of String => StoredObject
    @generation : UInt64 = 0_u64

    # Returns a fresh copy of the object's bytes at *path*.
    #
    # Raises `NotFoundError` if *path* does not exist.
    def get(path : String) : Bytes
      obj = @lock.read do
        @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
      end
      copy_bytes(obj.data)
    end

    # Returns a fresh copy of the object's bytes at *path*, or `nil` if absent.
    def get_if_exists(path : String) : Bytes?
      obj = @lock.read { @objects[path]? }
      obj ? copy_bytes(obj.data) : nil
    end

    # Performs a conditional read of *path* honoring `GetOptions#if_match` and
    # `GetOptions#if_none_match` under the store's read lock.
    def get_opts(path : String, options : GetOptions) : Bytes
      obj = @lock.read do
        @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
      end
      if im = options.if_match
        unless ObjectStore.etag_matches?(obj.e_tag, im)
          raise PreconditionFailedError.new(
            "If-Match precondition failed for #{path.inspect}: expected #{im.inspect}, got #{obj.e_tag.inspect}"
          )
        end
      end
      if inm = options.if_none_match
        if ObjectStore.etag_matches?(obj.e_tag, inm)
          raise NotModifiedError.new("Object at #{path.inspect} matched If-None-Match #{inm.inspect}")
        end
      end
      copy_bytes(obj.data)
    end

    # Returns a fresh copy of up to *length* bytes starting at *offset* from *path*.
    def get_range(path : String, offset : Int64, length : Int64) : Bytes
      obj = @lock.read do
        @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
      end
      data = obj.data
      return Bytes.empty if length <= 0_i64
      start = offset < 0_i64 ? 0_i64 : offset
      return Bytes.empty if start >= data.size.to_i64
      actual_len = Math.min(Math.min(length, data.size.to_i64 - start), Int32::MAX.to_i64).to_i32
      result = Bytes.new(actual_len)
      data[start.to_i32, actual_len].copy_to(result)
      result
    end

    # Returns the byte size of the object at *path*, raising `NotFoundError` if absent.
    def head_size(path : String) : Int64
      @lock.read do
        obj = @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
        obj.data.size.to_i64
      end
    end

    # Returns `ObjectMeta` (including `last_modified`, `e_tag`, and `version`)
    # for *path*, raising `NotFoundError` if absent.
    def head(path : String) : ObjectMeta
      @lock.read do
        obj = @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
        obj.to_meta(path)
      end
    end

    # Stores a defensive copy of *data* at *path*, overwriting any existing value.
    def put(path : String, data : Bytes) : Nil
      copy = copy_bytes(data)
      @lock.write { store_locked(path, copy) }
      nil
    end

    # Atomically stores *data* at *path* only if *path* does not already exist.
    # Returns `true` if created, `false` otherwise.
    def put_if_absent(path : String, data : Bytes) : Bool
      copy = copy_bytes(data)
      @lock.write do
        return false if @objects.has_key?(path)
        store_locked(path, copy)
        true
      end
    end

    # Atomically performs a conditional write under the store's write lock and
    # returns the resulting `ObjectMeta`.
    def put_opts(path : String, data : Bytes, mode : PutMode = PutMode::Overwrite) : ObjectMeta
      copy = copy_bytes(data)
      @lock.write do
        case mode.kind
        when .overwrite?
          store_locked(path, copy).to_meta(path)
        when .create?
          if @objects.has_key?(path)
            raise PreconditionFailedError.new("Object already exists in MemoryObjectStore: #{path.inspect}")
          end
          store_locked(path, copy).to_meta(path)
        when .update?
          expected = mode.e_tag.not_nil!
          existing = @objects[path]?
          unless existing && ObjectStore.etag_matches?(existing.e_tag, expected)
            raise PreconditionFailedError.new(
              "ETag mismatch in MemoryObjectStore for #{path.inspect}: expected #{expected.inspect}, got #{existing.try(&.e_tag).inspect}"
            )
          end
          store_locked(path, copy).to_meta(path)
        else
          raise ArgumentError.new("Unsupported PutMode: #{mode.kind}")
        end
      end
    end

    # Atomically copies *from* to *to*, overwriting *to* if it exists.
    def copy(from : String, to : String) : Nil
      @lock.write do
        src = @objects[from]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{from.inspect}")
        store_locked(to, src.data)
      end
    end

    # Atomically copies *from* to *to*, raising `PreconditionFailedError` if
    # *to* already exists.
    def copy_if_not_exists(from : String, to : String) : Nil
      @lock.write do
        src = @objects[from]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{from.inspect}")
        if @objects.has_key?(to)
          raise PreconditionFailedError.new("Destination already exists in MemoryObjectStore: #{to.inspect}")
        end
        store_locked(to, src.data)
      end
    end

    # Atomically moves *from* to *to*, overwriting *to* if it exists.
    def rename(from : String, to : String) : Nil
      @lock.write do
        src = @objects[from]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{from.inspect}")
        return if from == to
        store_locked(to, src.data)
        @objects.delete(from)
      end
    end

    # Lists all keys starting with *prefix* in sorted lexicographical order.
    def list(prefix : String = "") : Array(String)
      @lock.read do
        results = [] of String
        @objects.each_key do |key|
          results << key if prefix.empty? || key.starts_with?(prefix)
        end
        results.sort!
        results
      end
    end

    # Lists direct child objects and `/`-delimited common prefixes under *prefix*
    # in a single read-locked snapshot.
    def list_with_delimiter(prefix : String = "") : ListResult
      @lock.read do
        objects = [] of ObjectMeta
        prefixes = Set(String).new
        @objects.each do |key, obj|
          next unless key.starts_with?(prefix)
          suffix = key[prefix.size..]
          if slash_idx = suffix.index('/')
            prefixes << key[0, prefix.size + slash_idx + 1]
          else
            objects << obj.to_meta(key)
          end
        end
        objects.sort_by!(&.path)
        ListResult.new(objects: objects, common_prefixes: prefixes.to_a.sort!)
      end
    end

    # Returns `true` if *path* is currently stored.
    def exists?(path : String) : Bool
      @lock.read { @objects.has_key?(path) }
    end

    # Removes *path* from memory if present.
    def delete(path : String) : Nil
      @lock.write { @objects.delete(path) }
    end

    # Removes all *paths* under a single write lock and returns `paths.size`.
    def delete_many(paths : Array(String)) : Int32
      @lock.write do
        paths.each { |p| @objects.delete(p) }
        paths.size
      end
    end

    private def store_locked(path : String, data : Bytes) : StoredObject
      @generation &+= 1_u64
      ver = @generation.to_s
      etag = "\"#{ver}-#{data.size}\""
      obj = StoredObject.new(data, Time.utc, etag, ver)
      @objects[path] = obj
      obj
    end

    @[AlwaysInline]
    private def copy_bytes(data : Bytes) : Bytes
      return Bytes.empty if data.empty?
      copy = Bytes.new(data.size)
      data.copy_to(copy)
      copy
    end
  end

  # Alias for `MemoryObjectStore`.
  alias InMemoryObjectStore = MemoryObjectStore

  # Short alias for `MemoryObjectStore`.
  alias Memory = MemoryObjectStore
end
