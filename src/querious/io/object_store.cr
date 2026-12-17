require "file_utils"
require "random/secure"
require "querious-columnar"

module Querious
  module IOStore
    # Raised when an atomic compare-and-swap / conditional write (`If-None-Match`,
    # `put_if_absent`, ETag match) fails because the target precondition was not met.
    class PreconditionFailedError < Error
    end

    # Raised when a requested object does not exist in an `ObjectStore`.
    class NotFoundError < Error
    end

    # Pluggable object/file storage interface (DataFusion `object_store` equivalent).
    # Implement this module to connect S3, GCS, Azure Blob, HTTP, or custom stores.
    module ObjectStore
      abstract def get(path : String) : Bytes
      abstract def put(path : String, data : Bytes) : Nil
      abstract def list(prefix : String = "") : Array(String)
      abstract def exists?(path : String) : Bool
      abstract def delete(path : String) : Nil

      # Single-RPC conditional fetch: returns the object's bytes if it exists,
      # or `nil` if not found (avoiding a preceding `exists?` / `HEAD` round-trip).
      def get_if_exists(path : String) : Bytes?
        get(path)
      rescue NotFoundError | File::NotFoundError
        nil
      end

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
          @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
        end
      end

      def get_if_exists(path : String) : Bytes?
        @mutex.synchronize { @objects[path]? }
      end

      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        @mutex.synchronize do
          data = @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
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
          data = @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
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
    # crash-safe atomic durable `put`, atomic `put_if_absent`, and an optional
    # non-blocking `Fiber::ExecutionContext::Isolated` I/O worker pool when
    # compiled with `-Dexecution_context`.
    class LocalObjectStore
      include ObjectStore

      DEFAULT_IO_QUEUE_CAPACITY = 64

      getter root : String
      getter? durable : Bool
      getter io_workers : Int32

      @canonical_root : String
      @canonical_root_prefix : String

      {% if flag?(:execution_context) %}
        @io_jobs : Channel(Proc(Nil))? = nil
        @io_contexts : Array(Fiber::ExecutionContext::Isolated)? = nil
      {% end %}
      @closed = Atomic(Bool).new(false)

      def initialize(
        @root : String = "",
        @durable : Bool = true,
        @io_workers : Int32 = 0,
        io_queue_capacity : Int32 = DEFAULT_IO_QUEUE_CAPACITY,
      )
        raise ArgumentError.new("io_workers must be non-negative, got #{@io_workers}") if @io_workers < 0
        raise ArgumentError.new("io_queue_capacity must be positive, got #{io_queue_capacity}") if io_queue_capacity <= 0

        @canonical_root = @root.empty? ? "" : File.expand_path(@root)
        @canonical_root_prefix = if @canonical_root.empty?
                                   ""
                                 elsif @canonical_root == "/"
                                   "/"
                                 else
                                   "#{@canonical_root}/"
                                 end

        {% if flag?(:execution_context) %}
          if @io_workers > 0
            jobs = Channel(Proc(Nil)).new(io_queue_capacity)
            @io_jobs = jobs
            contexts = Array(Fiber::ExecutionContext::Isolated).new(@io_workers) do |i|
              Fiber::ExecutionContext::Isolated.new("querious-local-io-#{i}") do
                while (job = jobs.receive?)
                  job.call
                end
              end
            end
            @io_contexts = contexts
          end
        {% end %}
      end

      def io_pool_active? : Bool
        {% if flag?(:execution_context) %}
          !@io_jobs.nil? && !@closed.get
        {% else %}
          false
        {% end %}
      end

      def closed? : Bool
        @closed.get
      end

      def close : Nil
        return if @closed.swap(true)
        {% if flag?(:execution_context) %}
          @io_jobs.try(&.close)
        {% end %}
      end

      def resolve(path : String) : String
        raise ArgumentError.new("Invalid null byte in path") if path.includes?('\0')
        return path if @canonical_root.empty?

        if contains_parent_segment?(path)
          raise ArgumentError.new("Path traversal ('..') is not allowed in LocalObjectStore: #{path.inspect}")
        end

        return @canonical_root if path.empty?

        expanded = File.expand_path(path, @canonical_root)
        unless expanded == @canonical_root || expanded.starts_with?(@canonical_root_prefix)
          raise ArgumentError.new("Path escapes LocalObjectStore root #{@root.inspect}: #{path.inspect}")
        end
        expanded
      end

      private def contains_parent_segment?(path : String) : Bool
        start = 0
        bytes = path.to_slice
        len = bytes.size
        while start < len
          sep = start
          while sep < len && bytes[sep] != '/'.ord && bytes[sep] != '\\'.ord
            sep += 1
          end
          if sep - start == 2 && bytes[start] == '.'.ord && bytes[start + 1] == '.'.ord
            return true
          end
          start = sep + 1
        end
        false
      end

      def get(path : String) : Bytes
        full = resolve(path)
        run_io { File.read(full).to_slice }
      end

      def get_if_exists(path : String) : Bytes?
        full = resolve(path)
        run_io do
          begin
            File.read(full).to_slice
          rescue File::NotFoundError
            nil
          end
        end
      end

      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        return Bytes.empty if length <= 0_i64
        full = resolve(path)
        run_io do
          total = File.size(full).to_i64
          start = offset < 0_i64 ? 0_i64 : offset
          if start >= total
            Bytes.empty
          else
            actual_len = Math.min(Math.min(length, total - start), Int32::MAX.to_i64).to_i32
            result = Bytes.new(actual_len)
            File.open(full, "rb") do |f|
              f.seek(start, IO::Seek::Set)
              f.read_fully(result)
            end
            result
          end
        end
      end

      def head_size(path : String) : Int64
        full = resolve(path)
        run_io { File.size(full).to_i64 }
      end

      def open_read(path : String, &)
        file = open_read_io(path)
        begin
          yield file
        ensure
          file.close
        end
      end

      def open_read_io(path : String) : IO
        full = resolve(path)
        run_io { File.open(full, "rb") }
      end

      # Atomic durable write: writes to a sibling temp file, optionally calls
      # `fsync` (enabled by default), closes, and atomically renames into place.
      def put(path : String, data : Bytes) : Nil
        full = resolve(path)
        run_io do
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
      end

      # Atomic create-if-absent write.
      # Writes and fsyncs a sibling temp file, then atomically publishes it via
      # `File.link` (so readers never observe a half-written file, and concurrent
      # writers fail atomically with `File::AlreadyExistsError`). Falls back to
      # `O_CREAT | O_EXCL` on filesystems that do not support hard links.
      def put_if_absent(path : String, data : Bytes) : Bool
        full = resolve(path)
        run_io do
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
      end

      def open_write(path : String, &) : Nil
        full = resolve(path)
        tmp = "#{full}.tmp.#{Random::Secure.hex(6)}"
        file = run_io do
          ensure_parent_dir(full)
          File.open(tmp, "wb")
        end
        begin
          yield file
          run_io do
            file.flush
            file.fsync if @durable
            file.close
            File.rename(tmp, full)
          end
        rescue ex
          run_io do
            file.close unless file.closed?
            File.delete?(tmp)
          end
          raise ex
        end
      end

      def list(prefix : String = "") : Array(String)
        base = resolve(prefix)
        run_io do
          if Dir.exists?(base)
            Dir.children(base).sort!
          else
            [] of String
          end
        end
      end

      def exists?(path : String) : Bool
        full = resolve(path)
        run_io { File.exists?(full) }
      end

      def delete(path : String) : Nil
        full = resolve(path)
        run_io do
          File.delete(full) if File.exists?(full)
          nil
        end
      end

      private def run_io(&block : -> T) : T forall T
        {% if flag?(:execution_context) %}
          if jobs = @io_jobs
            raise IO::Error.new("LocalObjectStore is closed") if @closed.get
            ch = Channel(T | Exception).new(1)
            jobs.send(-> do
              begin
                ch.send(block.call)
              rescue ex
                ch.send(ex)
              end
            end)
            res = ch.receive
            raise res if res.is_a?(Exception)
            return res
          end
        {% end %}
        block.call
      end

      private def ensure_parent_dir(full : String) : Nil
        dir = File.dirname(full)
        return if dir.empty? || Dir.exists?(dir)
        5.times do
          begin
            Dir.mkdir_p(dir)
            return
          rescue File::AlreadyExistsError
            return if Dir.exists?(dir)
          end
        end
        Dir.mkdir_p(dir) unless Dir.exists?(dir)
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

    # Thread-safe URI scheme router (`file://`, `mem://`, custom `s3://`, etc.)
    # mapping schemes to `ObjectStore` instances.
    class ObjectStoreRegistry
      @mutex = Mutex.new
      @stores = {} of String => ObjectStore

      def initialize
        @stores["file"] = LocalObjectStore.new
        @stores["mem"] = MemoryObjectStore.new
      end

      def register(scheme : String, store : ObjectStore) : Nil
        @mutex.synchronize do
          @stores[scheme.downcase] = store
        end
      end

      def resolve(uri : String) : {ObjectStore, String}
        if idx = uri.index("://")
          scheme = uri[0...idx].downcase
          path = uri[(idx + 3)..]
          store = @mutex.synchronize { @stores[scheme]? }
          store ||= raise Error.new("No ObjectStore registered for scheme #{scheme.inspect}")
          {store, path}
        else
          store = @mutex.synchronize { @stores["file"] }
          {store, uri}
        end
      end
    end
  end
end
