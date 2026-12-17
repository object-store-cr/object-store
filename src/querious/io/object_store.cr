require "file_utils"
require "random/secure"
require "querious-columnar"

module Querious
  module IOStore
    # Raised when an atomic compare-and-swap / conditional write (`If-None-Match`,
    # `put_if_absent`, ETag match) fails because the target precondition was not met.
    class PreconditionFailedError < Error
    end

    # Pluggable object/file storage interface (DataFusion `object_store` equivalent).
    # Implement this module to connect S3, GCS, Azure Blob, HTTP, or custom stores.
    module ObjectStore
      abstract def get(path : String) : Bytes
      abstract def put(path : String, data : Bytes) : Nil
      abstract def list(prefix : String = "") : Array(String)
      abstract def exists?(path : String) : Bool
      abstract def delete(path : String) : Nil

      # Atomic compare-and-swap write: creates the object and returns `true`
      # only if `path` does not already exist; returns `false` if it exists.
      # Concrete stores override this with native atomic CAS (`If-None-Match: *`,
      # `O_CREAT | O_EXCL` / `link(2)`, mutex-synchronized check-and-set).
      def put_if_absent(path : String, data : Bytes) : Bool
        return false if exists?(path)
        put(path, data)
        true
      end

      # Deletes multiple objects and returns the count of deleted objects.
      # Remote stores (e.g. `S3ObjectStore`) override this with batch delete APIs.
      def delete_many(paths : Array(String)) : Int32
        count = 0
        paths.each do |path|
          delete(path)
          count += 1
        end
        count
      end

      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        return Bytes.empty if length <= 0_i64
        data = get(path)
        start = offset < 0_i64 ? 0_i64 : offset
        return Bytes.empty if start >= data.size.to_i64
        actual_len = Math.min(length, data.size.to_i64 - start).to_i32
        data[start.to_i32, actual_len]
      end

      def head_size(path : String) : Int64
        get(path).size.to_i64
      end

      def open_read(path : String, &)
        io = open_read_io(path)
        begin
          yield io
        ensure
          io.close
        end
      end

      # Opens a seekable `IO` for streaming reads. Caller owns and must `#close` it.
      def open_read_io(path : String) : IO
        IO::Memory.new(get(path), writable: false)
      end

      def open_write(path : String, &) : Nil
        io = IO::Memory.new
        yield io
        put(path, io.to_slice)
      end
    end

    # Thread-safe in-memory `ObjectStore` (ideal for tests and in-memory `mem://` URIs).
    class MemoryObjectStore
      include ObjectStore

      @mutex = Mutex.new
      @objects = {} of String => Bytes

      def get(path : String) : Bytes
        @mutex.synchronize do
          @objects[path]? || raise Error.new("Object not found in MemoryObjectStore: #{path.inspect}")
        end
      end

      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        @mutex.synchronize do
          data = @objects[path]? || raise Error.new("Object not found in MemoryObjectStore: #{path.inspect}")
          return Bytes.empty if length <= 0_i64
          start = offset < 0_i64 ? 0_i64 : offset
          return Bytes.empty if start >= data.size.to_i64
          actual_len = Math.min(length, data.size.to_i64 - start).to_i32
          result = Bytes.new(actual_len)
          data[start.to_i32, actual_len].copy_to(result)
          result
        end
      end

      def head_size(path : String) : Int64
        @mutex.synchronize do
          data = @objects[path]? || raise Error.new("Object not found in MemoryObjectStore: #{path.inspect}")
          data.size.to_i64
        end
      end

      def put(path : String, data : Bytes) : Nil
        copy = Bytes.new(data.size)
        data.copy_to(copy) unless data.empty?
        @mutex.synchronize { @objects[path] = copy }
      end

      def put_if_absent(path : String, data : Bytes) : Bool
        copy = Bytes.new(data.size)
        data.copy_to(copy) unless data.empty?
        @mutex.synchronize do
          return false if @objects.has_key?(path)
          @objects[path] = copy
          true
        end
      end

      def list(prefix : String = "") : Array(String)
        @mutex.synchronize do
          @objects.keys.select(&.starts_with?(prefix)).sort!
        end
      end

      def exists?(path : String) : Bool
        @mutex.synchronize { @objects.has_key?(path) }
      end

      def delete(path : String) : Nil
        @mutex.synchronize { @objects.delete(path) }
      end

      def delete_many(paths : Array(String)) : Int32
        @mutex.synchronize do
          paths.each { |p| @objects.delete(p) }
          paths.size
        end
      end
    end

    alias InMemoryObjectStore = MemoryObjectStore

    # Local filesystem `ObjectStore` with direct streaming `File.open`,
    # crash-safe atomic durable `put`, and atomic `put_if_absent`.
    class LocalObjectStore
      include ObjectStore

      getter root : String
      getter? durable : Bool

      def initialize(@root : String = "", @durable : Bool = true)
      end

      def resolve(path : String) : String
        @root.empty? ? path : File.join(@root, path)
      end

      def get(path : String) : Bytes
        File.read(resolve(path)).to_slice
      end

      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        full = resolve(path)
        total = File.size(full).to_i64
        return Bytes.empty if length <= 0_i64
        start = offset < 0_i64 ? 0_i64 : offset
        return Bytes.empty if start >= total
        actual_len = Math.min(length, total - start).to_i32
        result = Bytes.new(actual_len)
        File.open(full, "rb") do |f|
          f.seek(start, IO::Seek::Set)
          f.read_fully(result)
        end
        result
      end

      def head_size(path : String) : Int64
        File.size(resolve(path)).to_i64
      end

      def open_read(path : String, &)
        File.open(resolve(path), "rb") { |f| yield f }
      end

      def open_read_io(path : String) : IO
        File.open(resolve(path), "rb")
      end

      # Atomic durable write: writes to a sibling temp file, optionally calls
      # `fsync` (enabled by default), closes, and atomically renames into place.
      def put(path : String, data : Bytes) : Nil
        full = resolve(path)
        ensure_parent_dir(full)
        tmp = "#{full}.tmp.#{Random::Secure.hex(6)}"
        begin
          File.open(tmp, "wb") do |f|
            f.write(data) unless data.empty?
            f.flush
            f.fsync if @durable
          end
          File.rename(tmp, full)
        rescue ex
          File.delete?(tmp)
          raise ex
        end
      end

      # Atomic create-if-absent write.
      # Writes and fsyncs a sibling temp file, then atomically publishes it via
      # `File.link` (so readers never observe a half-written file, and concurrent
      # writers fail atomically with `File::AlreadyExistsError`). Falls back to
      # `O_CREAT | O_EXCL` on filesystems that do not support hard links.
      def put_if_absent(path : String, data : Bytes) : Bool
        full = resolve(path)
        ensure_parent_dir(full)
        tmp = "#{full}.tmp.#{Random::Secure.hex(6)}"
        begin
          File.open(tmp, "wb") do |f|
            f.write(data) unless data.empty?
            f.flush
            f.fsync if @durable
          end
          begin
            File.link(tmp, full)
            true
          rescue File::AlreadyExistsError
            false
          rescue ex : File::Error
            if ex.os_error.in?(Errno::EPERM, Errno::EOPNOTSUPP)
              put_if_absent_excl(full, data)
            else
              raise ex
            end
          end
        ensure
          File.delete?(tmp)
        end
      end

      def open_write(path : String, &) : Nil
        full = resolve(path)
        ensure_parent_dir(full)
        tmp = "#{full}.tmp.#{Random::Secure.hex(6)}"
        begin
          File.open(tmp, "wb") do |f|
            yield f
            f.flush
            f.fsync if @durable
          end
          File.rename(tmp, full)
        rescue ex
          File.delete?(tmp)
          raise ex
        end
      end

      def list(prefix : String = "") : Array(String)
        base = resolve(prefix)
        return [] of String unless Dir.exists?(base)
        Dir.children(base).sort!
      end

      def exists?(path : String) : Bool
        File.exists?(resolve(path))
      end

      def delete(path : String) : Nil
        full = resolve(path)
        File.delete(full) if File.exists?(full)
      end

      private def ensure_parent_dir(full : String) : Nil
        dir = File.dirname(full)
        Dir.mkdir_p(dir) unless dir.empty? || Dir.exists?(dir)
      end

      private def put_if_absent_excl(full : String, data : Bytes) : Bool
        fd = LibC.open(full, LibC::O_WRONLY | LibC::O_CREAT | LibC::O_EXCL, 0o644)
        if fd < 0
          errno = Errno.value
          return false if errno == Errno::EEXIST
          raise File::Error.from_os_error("Error opening file exclusively", errno, file: full)
        end
        io = IO::FileDescriptor.new(fd)
        begin
          io.write(data) unless data.empty?
          io.flush
          io.fsync if @durable
          true
        rescue ex
          io.close rescue nil
          File.delete?(full)
          raise ex
        ensure
          io.close unless io.closed?
        end
      end
    end

    # Routes URI schemes (`file://`, `mem://`, custom `s3://`, etc.) to `ObjectStore`s.
    class ObjectStoreRegistry
      @stores = {} of String => ObjectStore

      def initialize
        @stores["file"] = LocalObjectStore.new
        @stores["mem"] = MemoryObjectStore.new
      end

      def register(scheme : String, store : ObjectStore) : Nil
        @stores[scheme.downcase] = store
      end

      def resolve(uri : String) : {ObjectStore, String}
        if idx = uri.index("://")
          scheme = uri[0...idx].downcase
          path = uri[(idx + 3)..]
          store = @stores[scheme]? || raise Error.new("No ObjectStore registered for scheme #{scheme.inspect}")
          {store, path}
        else
          {@stores["file"], uri}
        end
      end
    end
  end
end
