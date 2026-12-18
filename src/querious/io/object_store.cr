require "file_utils"
require "random/secure"
require "querious-columnar"
{% if flag?(:unix) %}
  require "c/sys/stat"
{% end %}

module Querious
  module IOStore
    # Raised when an atomic compare-and-swap / conditional write (`If-None-Match`,
    # `put_if_absent`, ETag match) fails because the target precondition was not met.
    class PreconditionFailedError < Error
    end

    # Raised when a requested object does not exist in an `ObjectStore`.
    class NotFoundError < Error
    end

    # Raised when a conditional read (`If-None-Match`) indicates the object has not
    # changed since the caller's ETag (HTTP 304 Not Modified).
    class NotModifiedError < Error
    end

    # Metadata describing a stored object (Rust `object_store::ObjectMeta` equivalent).
    struct ObjectMeta
      getter path : String
      getter size : Int64
      getter last_modified : Time?
      getter e_tag : String?
      getter version : String?

      def initialize(
        @path : String,
        @size : Int64,
        @last_modified : Time? = nil,
        @e_tag : String? = nil,
        @version : String? = nil,
      )
      end
    end

    # Conditional write mode for `ObjectStore#put_opts` (Rust `object_store::PutMode`).
    struct PutMode
      enum Kind
        Overwrite
        Create
        Update
      end

      getter kind : Kind
      getter e_tag : String?

      def initialize(@kind : Kind, @e_tag : String? = nil)
        if @kind.update? && (@e_tag.nil? || @e_tag.not_nil!.empty?)
          raise ArgumentError.new("PutMode.update requires a non-empty e_tag")
        end
      end

      def self.overwrite : PutMode
        new(Kind::Overwrite)
      end

      def self.create : PutMode
        new(Kind::Create)
      end

      def self.update(e_tag : String) : PutMode
        new(Kind::Update, e_tag)
      end

      Overwrite = PutMode.overwrite
      Create    = PutMode.create

      def overwrite? : Bool
        @kind.overwrite?
      end

      def create? : Bool
        @kind.create?
      end

      def update? : Bool
        @kind.update?
      end
    end

    # Conditional read options for `ObjectStore#get_opts` (Rust `object_store::GetOptions`).
    struct GetOptions
      getter if_match : String?
      getter if_none_match : String?

      def initialize(
        @if_match : String? = nil,
        @if_none_match : String? = nil,
      )
      end
    end

    # Result of a delimiter-based listing (`ObjectStore#list_with_delimiter`).
    struct ListResult
      getter objects : Array(ObjectMeta)
      getter common_prefixes : Array(String)

      def initialize(
        @objects : Array(ObjectMeta) = [] of ObjectMeta,
        @common_prefixes : Array(String) = [] of String,
      )
      end
    end

    # Streaming multipart upload handle returned by `ObjectStore#put_multipart`.
    module MultipartUpload
      abstract def put_part(data : Bytes) : Nil
      abstract def complete : Nil
      abstract def abort : Nil
      abstract def closed? : Bool
    end

    # Default `MultipartUpload` implementation that buffers parts and commits
    # them via `ObjectStore#open_write` on `#complete`.
    class BufferedMultipartUpload
      include MultipartUpload

      getter path : String
      getter? closed : Bool = false

      @store : ObjectStore
      @parts = [] of Bytes
      @mutex = Mutex.new

      def initialize(@store : ObjectStore, @path : String)
      end

      def put_part(data : Bytes) : Nil
        @mutex.synchronize do
          raise IO::Error.new("MultipartUpload for #{@path.inspect} is already closed") if @closed
          return if data.empty?
          copy = Bytes.new(data.size)
          data.copy_to(copy)
          @parts << copy
        end
      end

      def complete : Nil
        parts = @mutex.synchronize do
          raise IO::Error.new("MultipartUpload for #{@path.inspect} is already closed") if @closed
          @closed = true
          p = @parts
          @parts = [] of Bytes
          p
        end

        @store.open_write(@path) do |io|
          parts.each { |chunk| io.write(chunk) }
        end
      end

      def abort : Nil
        @mutex.synchronize do
          return if @closed
          @closed = true
          @parts.clear
        end
      end
    end

    # Compares two ETag strings tolerating optional surrounding double-quotes or weak `W/` prefixes.
    protected def self.etag_matches?(actual : String?, expected : String) : Bool
      return true if expected == "*"
      return false unless actual
      normalize_etag(actual) == normalize_etag(expected)
    end

    protected def self.normalize_etag(etag : String) : String
      s = etag.strip
      s = s[2..] if s.starts_with?("W/") || s.starts_with?("w/")
      if s.size >= 2 && s.starts_with?('"') && s.ends_with?('"')
        s[1..-2]
      else
        s
      end
    end

    # Pluggable object/file storage interface (DataFusion `object_store` equivalent).
    # Implement this module to connect S3, GCS, Azure Blob, HTTP, or custom stores.
    module ObjectStore
      DEFAULT_COALESCE_GAP = 64_i64 * 1024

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
        data = get(path)
        return Bytes.empty if length <= 0_i64
        start = offset < 0_i64 ? 0_i64 : offset
        return Bytes.empty if start >= data.size.to_i64
        actual_len = Math.min(Math.min(length, data.size.to_i64 - start), Int32::MAX.to_i64).to_i32
        data[start.to_i32, actual_len]
      end

      # Fetches multiple byte ranges (`{offset, length}` pairs), coalescing nearby
      # or overlapping ranges within `coalesce_gap` bytes into fewer `get_range`
      # calls while returning slices in the exact order of `ranges`.
      def get_ranges(
        path : String,
        ranges : Array({Int64, Int64}),
        coalesce_gap : Int64 = DEFAULT_COALESCE_GAP,
      ) : Array(Bytes)
        return [] of Bytes if ranges.empty?
        gap = coalesce_gap < 0_i64 ? 0_i64 : coalesce_gap

        results = Array(Bytes).new(ranges.size, Bytes.empty)
        non_empty = [] of {Int32, Int64, Int64} # {orig_idx, start, end_exclusive}
        ranges.each_with_index do |(offset, length), idx|
          next if length <= 0_i64
          start = offset < 0_i64 ? 0_i64 : offset
          end_ex = (length > Int64::MAX - start) ? Int64::MAX : (start + length)
          non_empty << {idx, start, end_ex}
        end
        if non_empty.empty?
          # Ensure missing object still raises NotFoundError consistently with get_range
          head_size(path)
          return results
        end

        non_empty.sort! do |a, b|
          cmp = a[1] <=> b[1]
          cmp != 0 ? cmp : (a[2] <=> b[2])
        end

        i = 0
        n = non_empty.size
        while i < n
          span_start = non_empty[i][1]
          span_end = non_empty[i][2]
          j = i + 1
          while j < n
            next_start = non_empty[j][1]
            next_end = non_empty[j][2]
            limit = (gap > Int64::MAX - span_end) ? Int64::MAX : (span_end + gap)
            break if next_start > limit
            span_end = next_end if next_end > span_end
            j += 1
          end

          span_len = span_end - span_start
          fetched = get_range(path, span_start, span_len)

          k = i
          while k < j
            orig_idx, req_start, req_end = non_empty[k]
            rel_start = req_start - span_start
            if rel_start < fetched.size.to_i64
              req_len = req_end - req_start
              avail = fetched.size.to_i64 - rel_start
              take = Math.min(Math.min(req_len, avail), Int32::MAX.to_i64).to_i32
              if take > 0
                slice = Bytes.new(take)
                fetched[rel_start.to_i32, take].copy_to(slice)
                results[orig_idx] = slice
              end
            end
            k += 1
          end

          i = j
        end

        results
      end

      def head_size(path : String) : Int64
        get(path).size.to_i64
      end

      # Returns metadata (`ObjectMeta`) for the object at `path`, raising
      # `NotFoundError` if absent.
      def head(path : String) : ObjectMeta
        ObjectMeta.new(path: path, size: head_size(path))
      end

      # Conditional write supporting `PutMode::Overwrite`, `PutMode::Create`, and
      # `PutMode.update(e_tag)`, raising `PreconditionFailedError` on mismatch or
      # create collision.
      def put_opts(path : String, data : Bytes, mode : PutMode = PutMode::Overwrite) : ObjectMeta
        case mode.kind
        when .overwrite?
          put(path, data)
          head(path)
        when .create?
          unless put_if_absent(path, data)
            raise PreconditionFailedError.new("Object already exists at #{path.inspect}")
          end
          head(path)
        when .update?
          expected = mode.e_tag.not_nil!
          meta = begin
            head(path)
          rescue NotFoundError
            raise PreconditionFailedError.new("Object not found for conditional update at #{path.inspect}")
          end
          unless IOStore.etag_matches?(meta.e_tag, expected)
            raise PreconditionFailedError.new(
              "ETag mismatch for #{path.inspect}: expected #{expected.inspect}, got #{meta.e_tag.inspect}"
            )
          end
          put(path, data)
          head(path)
        else
          raise ArgumentError.new("Unsupported PutMode: #{mode.kind}")
        end
      end

      # Conditional read supporting `if_match` (`PreconditionFailedError` on mismatch)
      # and `if_none_match` (`NotModifiedError` on match).
      def get_opts(path : String, options : GetOptions) : Bytes
        if options.if_match || options.if_none_match
          meta = head(path)
          if im = options.if_match
            unless IOStore.etag_matches?(meta.e_tag, im)
              raise PreconditionFailedError.new(
                "If-Match precondition failed for #{path.inspect}: expected #{im.inspect}, got #{meta.e_tag.inspect}"
              )
            end
          end
          if inm = options.if_none_match
            if IOStore.etag_matches?(meta.e_tag, inm)
              raise NotModifiedError.new("Object at #{path.inspect} matched If-None-Match #{inm.inspect}")
            end
          end
        end
        get(path)
      end

      # Copies an object from `from` to `to`, overwriting `to` if it exists.
      def copy(from : String, to : String) : Nil
        data = get(from)
        put(to, data)
      end

      # Copies an object from `from` to `to`, raising `PreconditionFailedError`
      # if `to` already exists.
      def copy_if_not_exists(from : String, to : String) : Nil
        data = get(from)
        unless put_if_absent(to, data)
          raise PreconditionFailedError.new("Destination already exists: #{to.inspect}")
        end
      end

      # Moves an object from `from` to `to`, overwriting `to` if it exists.
      def rename(from : String, to : String) : Nil
        if from == to
          # Ensure source exists
          head_size(from)
          return
        end
        copy(from, to)
        delete(from)
      end

      # Lists objects and common `/`-delimited directory prefixes immediately
      # under `prefix` (Rust `object_store::ObjectStore::list_with_delimiter`).
      def list_with_delimiter(prefix : String = "") : ListResult
        keys = list(prefix)
        objects = [] of ObjectMeta
        prefixes = Set(String).new

        keys.each do |key|
          suffix = key[prefix.size..]
          if slash_idx = suffix.index('/')
            prefixes << key[0, prefix.size + slash_idx + 1]
          else
            begin
              objects << head(key)
            rescue NotFoundError
              # Object removed concurrently during listing
            end
          end
        end

        objects.sort_by!(&.path)
        ListResult.new(objects: objects, common_prefixes: prefixes.to_a.sort!)
      end

      # Starts a streaming multipart upload for `path`.
      def put_multipart(path : String) : MultipartUpload
        BufferedMultipartUpload.new(self, path)
      end

      # Block helper for `put_multipart`: automatically completes on normal exit
      # and aborts on exception.
      def put_multipart(path : String, &) : Nil
        upload = put_multipart(path)
        begin
          yield upload
          upload.complete unless upload.closed?
        rescue ex
          upload.abort unless upload.closed?
          raise ex
        end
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

    # Writable streaming `IO` adapter backed by any `MultipartUpload`.
    # Buffers small writes up to `chunk_size` (default 64 KiB) before emitting
    # parts to the underlying `MultipartUpload`.
    class MultipartWriteIO < IO
      DEFAULT_CHUNK_SIZE = 64 * 1024

      @upload : MultipartUpload
      @chunk_size : Int32
      @buf : IO::Memory
      @closed = false

      def initialize(@upload : MultipartUpload, @chunk_size : Int32 = DEFAULT_CHUNK_SIZE)
        @buf = IO::Memory.new(Math.min(@chunk_size, 4096))
      end

      def read(slice : Bytes) : Int32
        raise IO::Error.new("MultipartWriteIO is write-only")
      end

      def write(slice : Bytes) : Nil
        check_open
        return if slice.empty?
        if @buf.size == 0 && slice.size >= @chunk_size
          @upload.put_part(slice)
          return
        end
        @buf.write(slice)
        flush if @buf.size >= @chunk_size
      end

      def flush : Nil
        check_open
        return if @buf.size == 0
        @upload.put_part(@buf.to_slice)
        @buf.clear
      end

      def closed? : Bool
        @closed
      end

      def close : Nil
        return if @closed
        @closed = true
        @buf.clear
      end
    end

    # Thread-safe in-memory `ObjectStore` (ideal for tests and in-memory `mem://` URIs).
    class MemoryObjectStore
      include ObjectStore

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

      @mutex = Mutex.new
      @objects = {} of String => StoredObject
      @generation : UInt64 = 0_u64

      def get(path : String) : Bytes
        @mutex.synchronize do
          obj = @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
          copy_bytes(obj.data)
        end
      end

      def get_if_exists(path : String) : Bytes?
        @mutex.synchronize do
          obj = @objects[path]?
          obj ? copy_bytes(obj.data) : nil
        end
      end

      def get_opts(path : String, options : GetOptions) : Bytes
        @mutex.synchronize do
          obj = @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
          if im = options.if_match
            unless IOStore.etag_matches?(obj.e_tag, im)
              raise PreconditionFailedError.new(
                "If-Match precondition failed for #{path.inspect}: expected #{im.inspect}, got #{obj.e_tag.inspect}"
              )
            end
          end
          if inm = options.if_none_match
            if IOStore.etag_matches?(obj.e_tag, inm)
              raise NotModifiedError.new("Object at #{path.inspect} matched If-None-Match #{inm.inspect}")
            end
          end
          copy_bytes(obj.data)
        end
      end

      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        @mutex.synchronize do
          obj = @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
          data = obj.data
          return Bytes.empty if length <= 0_i64
          start = offset < 0_i64 ? 0_i64 : offset
          return Bytes.empty if start >= data.size.to_i64
          actual_len = Math.min(Math.min(length, data.size.to_i64 - start), Int32::MAX.to_i64).to_i32
          result = Bytes.new(actual_len)
          data[start.to_i32, actual_len].copy_to(result)
          result
        end
      end

      def head_size(path : String) : Int64
        @mutex.synchronize do
          obj = @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
          obj.data.size.to_i64
        end
      end

      def head(path : String) : ObjectMeta
        @mutex.synchronize do
          obj = @objects[path]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{path.inspect}")
          obj.to_meta(path)
        end
      end

      def put(path : String, data : Bytes) : Nil
        copy = copy_bytes(data)
        @mutex.synchronize { store_locked(path, copy) }
        nil
      end

      def put_if_absent(path : String, data : Bytes) : Bool
        copy = copy_bytes(data)
        @mutex.synchronize do
          return false if @objects.has_key?(path)
          store_locked(path, copy)
          true
        end
      end

      def put_opts(path : String, data : Bytes, mode : PutMode = PutMode::Overwrite) : ObjectMeta
        copy = copy_bytes(data)
        @mutex.synchronize do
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
            unless existing && IOStore.etag_matches?(existing.e_tag, expected)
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

      def copy(from : String, to : String) : Nil
        @mutex.synchronize do
          src = @objects[from]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{from.inspect}")
          store_locked(to, copy_bytes(src.data))
        end
      end

      def copy_if_not_exists(from : String, to : String) : Nil
        @mutex.synchronize do
          src = @objects[from]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{from.inspect}")
          if @objects.has_key?(to)
            raise PreconditionFailedError.new("Destination already exists in MemoryObjectStore: #{to.inspect}")
          end
          store_locked(to, copy_bytes(src.data))
        end
      end

      def rename(from : String, to : String) : Nil
        @mutex.synchronize do
          src = @objects[from]? || raise NotFoundError.new("Object not found in MemoryObjectStore: #{from.inspect}")
          return if from == to
          store_locked(to, copy_bytes(src.data))
          @objects.delete(from)
        end
      end

      def list(prefix : String = "") : Array(String)
        @mutex.synchronize do
          @objects.keys.select(&.starts_with?(prefix)).sort!
        end
      end

      def list_with_delimiter(prefix : String = "") : ListResult
        @mutex.synchronize do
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

    alias InMemoryObjectStore = MemoryObjectStore

    # Local filesystem `ObjectStore` with direct streaming `File.open`,
    # crash-safe atomic durable `put` (file + parent-dir fsync), atomic `put_if_absent`,
    # recursive prefix `list`, streaming `MultipartUpload`, and an optional
    # non-blocking `Fiber::ExecutionContext::Isolated` I/O worker pool when
    # compiled with `-Dexecution_context`.
    class LocalObjectStore
      include ObjectStore

      DEFAULT_IO_QUEUE_CAPACITY = 64

      # Streaming temp-file-backed `MultipartUpload` for `LocalObjectStore`.
      class LocalMultipartUpload
        include MultipartUpload

        getter path : String
        getter? closed : Bool = false

        @store : LocalObjectStore
        @full_path : String
        @tmp_path : String
        @file : File
        @mutex = Mutex.new

        def initialize(@store : LocalObjectStore, @path : String, @full_path : String, @tmp_path : String, @file : File)
        end

        def put_part(data : Bytes) : Nil
          @mutex.synchronize do
            raise IO::Error.new("LocalMultipartUpload for #{@path.inspect} is already closed") if @closed
            @file.write(data) unless data.empty?
          end
        end

        def complete : Nil
          @mutex.synchronize do
            raise IO::Error.new("LocalMultipartUpload for #{@path.inspect} is already closed") if @closed
            @closed = true
            begin
              @file.flush
              @file.fsync if @store.durable?
              @file.close
              File.rename(@tmp_path, @full_path)
              @store.fsync_parent_dir(@full_path)
            rescue ex
              @file.close unless @file.closed?
              File.delete?(@tmp_path)
              raise ex
            end
          end
        end

        def abort : Nil
          @mutex.synchronize do
            return if @closed
            @closed = true
            @file.close unless @file.closed?
            File.delete?(@tmp_path)
          end
        end
      end

      getter root : String
      getter? durable : Bool
      getter io_workers : Int32

      @canonical_root : String
      @canonical_root_prefix : String
      @cas_mutex = Mutex.new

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
        run_io do
          begin
            File.read(full).to_slice
          rescue File::NotFoundError
            raise NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
          end
        end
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

      def get_opts(path : String, options : GetOptions) : Bytes
        full = resolve(path)
        run_io do
          if options.if_match || options.if_none_match
            meta = stat_meta_unlocked(path, full)
            if im = options.if_match
              unless IOStore.etag_matches?(meta.e_tag, im)
                raise PreconditionFailedError.new(
                  "If-Match precondition failed for #{path.inspect}: expected #{im.inspect}, got #{meta.e_tag.inspect}"
                )
              end
            end
            if inm = options.if_none_match
              if IOStore.etag_matches?(meta.e_tag, inm)
                raise NotModifiedError.new("Object at #{path.inspect} matched If-None-Match #{inm.inspect}")
              end
            end
          end
          begin
            File.read(full).to_slice
          rescue File::NotFoundError
            raise NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
          end
        end
      end

      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        full = resolve(path)
        run_io do
          total = begin
            File.size(full).to_i64
          rescue File::NotFoundError
            raise NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
          end
          if length <= 0_i64
            Bytes.empty
          else
            start = offset < 0_i64 ? 0_i64 : offset
            if start >= total
              Bytes.empty
            else
              actual_len = Math.min(Math.min(length, total - start), Int32::MAX.to_i64).to_i32
              result = Bytes.new(actual_len)
              begin
                File.open(full, "rb") do |f|
                  f.seek(start, IO::Seek::Set)
                  f.read_fully(result)
                end
              rescue File::NotFoundError
                raise NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
              end
              result
            end
          end
        end
      end

      def head_size(path : String) : Int64
        full = resolve(path)
        run_io do
          begin
            File.size(full).to_i64
          rescue File::NotFoundError
            raise NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
          end
        end
      end

      def head(path : String) : ObjectMeta
        full = resolve(path)
        run_io { stat_meta_unlocked(path, full) }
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
        run_io do
          begin
            File.open(full, "rb")
          rescue File::NotFoundError
            raise NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
          end
        end
      end

      # Atomic durable write: writes to a sibling temp file, optionally calls
      # `fsync` (enabled by default), closes, atomically renames into place,
      # and fsyncs the parent directory.
      def put(path : String, data : Bytes) : Nil
        full = resolve(path)
        run_io do
          put_atomic_unlocked(full, data)
        end
      end

      # Atomic create-if-absent write.
      # Writes and fsyncs a sibling temp file, then atomically publishes it via
      # `File.link` (so readers never observe a half-written file, and concurrent
      # writers fail atomically with `File::AlreadyExistsError`), followed by a
      # parent-directory `fsync`. Falls back to `O_CREAT | O_EXCL` on filesystems
      # that do not support hard links.
      def put_if_absent(path : String, data : Bytes) : Bool
        full = resolve(path)
        run_io do
          put_if_absent_unlocked(full, data)
        end
      end

      def put_opts(path : String, data : Bytes, mode : PutMode = PutMode::Overwrite) : ObjectMeta
        full = resolve(path)
        case mode.kind
        when .overwrite?
          run_io do
            put_atomic_unlocked(full, data)
            stat_meta_unlocked(path, full)
          end
        when .create?
          run_io do
            unless put_if_absent_unlocked(full, data)
              raise PreconditionFailedError.new("Object already exists in LocalObjectStore: #{path.inspect}")
            end
            stat_meta_unlocked(path, full)
          end
        when .update?
          expected = mode.e_tag.not_nil!
          @cas_mutex.synchronize do
            run_io do
              meta = begin
                stat_meta_unlocked(path, full)
              rescue NotFoundError
                raise PreconditionFailedError.new("Object not found for conditional update in LocalObjectStore: #{path.inspect}")
              end
              unless IOStore.etag_matches?(meta.e_tag, expected)
                raise PreconditionFailedError.new(
                  "ETag mismatch in LocalObjectStore for #{path.inspect}: expected #{expected.inspect}, got #{meta.e_tag.inspect}"
                )
              end
              put_atomic_unlocked(full, data)
              stat_meta_unlocked(path, full)
            end
          end
        else
          raise ArgumentError.new("Unsupported PutMode: #{mode.kind}")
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
            fsync_parent_dir(full)
          end
        rescue ex
          run_io do
            file.close unless file.closed?
            File.delete?(tmp)
          end
          raise ex
        end
      end

      def put_multipart(path : String) : MultipartUpload
        full = resolve(path)
        tmp = "#{full}.tmp.#{Random::Secure.hex(6)}"
        file = run_io do
          ensure_parent_dir(full)
          File.open(tmp, "wb")
        end
        LocalMultipartUpload.new(self, path, full, tmp, file)
      end

      def rename(from : String, to : String) : Nil
        from_full = resolve(from)
        to_full = resolve(to)
        run_io do
          unless File.exists?(from_full)
            raise NotFoundError.new("Object not found in LocalObjectStore: #{from.inspect}")
          end
          unless from_full == to_full
            ensure_parent_dir(to_full)
            File.rename(from_full, to_full)
            fsync_parent_dir(to_full)
            from_dir = File.dirname(from_full)
            fsync_dir(from_dir) if from_dir != File.dirname(to_full)
          end
          nil
        end
      end

      # Walks recursively under root, returning full relative keys matching
      # `starts_with?(prefix)` in sorted lexicographical order (matching
      # `MemoryObjectStore` and `S3ObjectStore` semantics).
      def list(prefix : String = "") : Array(String)
        resolved = resolve(prefix)
        run_io do
          results = [] of String
          if @canonical_root.empty?
            list_unrooted_unlocked(prefix, results)
          else
            rel_prefix = if prefix.empty? || resolved == @canonical_root
                           ""
                         else
                           rel = resolved[@canonical_root_prefix.size..].rstrip('/')
                           prefix.ends_with?('/') && !rel.empty? ? "#{rel}/" : rel
                         end

            if rel_prefix.empty?
              collect_files_recursive(@canonical_root, "", "", results) if Dir.exists?(@canonical_root)
            elsif rel_prefix.ends_with?('/')
              if Dir.exists?(resolved)
                collect_files_recursive(resolved, rel_prefix.rstrip('/'), rel_prefix, results)
              end
            else
              # Walk from parent directory so both directory prefixes (`foo/a.txt`)
              # and partial filename prefixes (`foobar.txt`) match `list("foo")`.
              parent_fs = File.dirname(resolved)
              parent_rel = if parent_fs == @canonical_root
                             ""
                           elsif parent_fs.starts_with?(@canonical_root_prefix)
                             parent_fs[@canonical_root_prefix.size..]
                           else
                             ""
                           end
              if Dir.exists?(parent_fs)
                collect_files_recursive(parent_fs, parent_rel, rel_prefix, results)
              end
            end
          end
          results.sort!
          results
        end
      end

      def list_with_delimiter(prefix : String = "") : ListResult
        keys = list(prefix)
        objects = [] of ObjectMeta
        prefixes = Set(String).new

        keys.each do |key|
          suffix = key[prefix.size..]
          if slash_idx = suffix.index('/')
            prefixes << key[0, prefix.size + slash_idx + 1]
          else
            begin
              objects << head(key)
            rescue NotFoundError
            end
          end
        end

        objects.sort_by!(&.path)
        ListResult.new(objects: objects, common_prefixes: prefixes.to_a.sort!)
      end

      def exists?(path : String) : Bool
        full = resolve(path)
        run_io { File.exists?(full) && !File.directory?(full) }
      end

      def delete(path : String) : Nil
        full = resolve(path)
        run_io do
          if File.exists?(full)
            File.delete(full)
            fsync_parent_dir(full)
          end
          nil
        end
      end

      protected def fsync_parent_dir(full_path : String) : Nil
        fsync_dir(File.dirname(full_path))
      end

      private def fsync_dir(dir_path : String) : Nil
        return unless @durable
        {% if flag?(:unix) %}
          dir = dir_path.empty? ? "." : dir_path
          fd = LibC.open(dir, LibC::O_RDONLY)
          return if fd < 0
          begin
            LibC.fsync(fd)
          ensure
            LibC.close(fd)
          end
        {% end %}
      end

      private def put_atomic_unlocked(full : String, data : Bytes) : Nil
        ensure_parent_dir(full)
        tmp = "#{full}.tmp.#{Random::Secure.hex(6)}"
        begin
          File.open(tmp, "wb") do |f|
            f.write(data) unless data.empty?
            f.flush
            f.fsync if @durable
          end
          File.rename(tmp, full)
          fsync_parent_dir(full)
        rescue ex
          File.delete?(tmp)
          raise ex
        end
      end

      private def put_if_absent_unlocked(full : String, data : Bytes) : Bool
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
            fsync_parent_dir(full)
            true
          rescue File::AlreadyExistsError
            false
          rescue ex : File::Error
            if ex.os_error.in?(Errno::EPERM, Errno::EOPNOTSUPP)
              created = put_if_absent_excl(full, data)
              fsync_parent_dir(full) if created
              created
            else
              raise ex
            end
          end
        ensure
          File.delete?(tmp)
        end
      end

      private def stat_meta_unlocked(logical_path : String, full : String) : ObjectMeta
        info = begin
          File.info(full)
        rescue File::NotFoundError
          raise NotFoundError.new("Object not found in LocalObjectStore: #{logical_path.inspect}")
        end
        if info.directory?
          raise NotFoundError.new("Object not found in LocalObjectStore (is a directory): #{logical_path.inspect}")
        end
        size = info.size.to_i64
        mtime = info.modification_time
        inode = 0_u64
        {% if flag?(:unix) %}
          if LibC.stat(full, out st) == 0
            inode = st.st_ino.to_u64
          end
        {% end %}
        etag = "\"#{inode}-#{mtime.to_unix_ns}-#{size}\""
        ObjectMeta.new(
          path: logical_path,
          size: size,
          last_modified: mtime,
          e_tag: etag,
          version: nil,
        )
      end

      private def collect_files_recursive(
        dir_fs : String,
        rel_dir : String,
        match_prefix : String,
        out_paths : Array(String),
      ) : Nil
        Dir.each_child(dir_fs) do |child|
          next if child.includes?(".tmp.")
          child_fs = File.join(dir_fs, child)
          child_rel = rel_dir.empty? ? child : "#{rel_dir}/#{child}"
          if File.directory?(child_fs)
            if match_prefix.empty? || child_rel.starts_with?(match_prefix) || match_prefix.starts_with?("#{child_rel}/")
              collect_files_recursive(child_fs, child_rel, match_prefix, out_paths)
            end
          else
            if match_prefix.empty? || child_rel.starts_with?(match_prefix)
              out_paths << child_rel
            end
          end
        end
      rescue File::NotFoundError
        # Directory removed concurrently during traversal
      end

      private def list_unrooted_unlocked(prefix : String, out_paths : Array(String)) : Nil
        if prefix.empty?
          collect_files_recursive(".", "", "", out_paths)
        elsif prefix.ends_with?('/')
          base = prefix.rstrip('/')
          collect_files_recursive(base, base, prefix, out_paths) if Dir.exists?(base)
        else
          parent = File.dirname(prefix)
          parent_rel = parent == "." ? "" : parent
          if Dir.exists?(parent)
            collect_files_recursive(parent, parent_rel, prefix, out_paths)
          end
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
