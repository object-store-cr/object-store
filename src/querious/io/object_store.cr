require "file_utils"
require "querious-columnar"

module Querious
  module IOStore
    # Pluggable object/file storage interface (DataFusion `object_store` equivalent).
    # Implement this module to connect S3, GCS, Azure Blob, HTTP, or custom stores.
    module ObjectStore
      abstract def get(path : String) : Bytes
      abstract def put(path : String, data : Bytes) : Nil
      abstract def list(prefix : String = "") : Array(String)
      abstract def exists?(path : String) : Bool
      abstract def delete(path : String) : Nil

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
        io = IO::Memory.new(get(path), writable: false)
        yield io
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
        data.copy_to(copy)
        @mutex.synchronize { @objects[path] = copy }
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
    end

    # Local filesystem `ObjectStore` with direct streaming `File.open`.
    class LocalObjectStore
      include ObjectStore

      getter root : String

      def initialize(@root : String = "")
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

      def put(path : String, data : Bytes) : Nil
        full = resolve(path)
        dir = File.dirname(full)
        Dir.mkdir_p(dir) unless dir.empty? || Dir.exists?(dir)
        File.write(full, data)
      end

      def open_write(path : String, &) : Nil
        full = resolve(path)
        dir = File.dirname(full)
        Dir.mkdir_p(dir) unless dir.empty? || Dir.exists?(dir)
        File.open(full, "wb") { |f| yield f }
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
