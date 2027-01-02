require "file_utils"
require "random/secure"
require "sync"
{% if flag?(:unix) %}
  require "c/sys/mman"
  require "c/sys/stat"
{% end %}
require "./store"
require "./multipart"

module ObjectStore
  # Local filesystem `ObjectStore` implementation (also aliased as
  # `ObjectStore::Local`).
  #
  # Provides:
  # - Direct streaming file I/O with path-traversal protection when rooted
  # - Crash-safe atomic durable `#put` (write sibling temp file -> optional
  #   `fsync` -> atomic `rename` -> parent-directory `fsync`)
  # - Atomic `#put_if_absent` via hard-link publication (`File.link`, with
  #   `O_CREAT | O_EXCL` fallback) and striped-lock ETag CAS in `#put_opts`
  # - Recursive prefix `#list` and single-level `#list_with_delimiter`
  # - Temp-file-backed streaming `#put_multipart` (`LocalMultipartUpload`)
  # - Optional read-only `mmap` LRU cache (`use_mmap: true` on Unix) with
  #   zero-copy `#with_mapped_slice`, `#with_mapped_range`, and `MmapReadIO`
  # - Optional non-blocking `Fiber::ExecutionContext::Isolated` I/O worker pool
  #   (`io_workers:`) when compiled with `-Dexecution_context`
  #
  # ```
  # store = ObjectStore::LocalObjectStore.new(
  #   root: "/tmp/my-object-store",
  #   durable: true,
  #   use_mmap: true,
  #   io_workers: 4,
  # )
  #
  # begin
  #   store.put("data/sample.bin", Bytes.new(8192, 42_u8))
  #   checksum = store.with_mapped_slice("data/sample.bin") do |slice|
  #     slice.size
  #   end
  # ensure
  #   store.close
  # end
  # ```
  class LocalObjectStore
    include ObjectStore

    # Default bounded queue capacity for the optional isolated I/O worker pool.
    DEFAULT_IO_QUEUE_CAPACITY = 64

    # Default maximum number of cached `mmap` file mappings when `use_mmap: true`.
    DEFAULT_MAX_MMAP_ENTRIES = 128

    # Default minimum file size in bytes (4 KiB) eligible for `mmap` caching.
    DEFAULT_MIN_MMAP_SIZE = 4096_i64

    # :nodoc:
    CAS_LOCK_STRIPES = 64
    {% if flag?(:unix) %}
      private O_CLOEXEC_FLAG = {{ LibC.has_constant?(:O_CLOEXEC) ? LibC::O_CLOEXEC : 0 }}
    {% end %}

    # Shared atomic telemetry counters for the `LocalObjectStore` `mmap` cache.
    class MmapStats
      @hits = Atomic(Int64).new(0_i64)
      @misses = Atomic(Int64).new(0_i64)
      @evictions = Atomic(Int64).new(0_i64)
      @unmaps = Atomic(Int64).new(0_i64)

      # :nodoc:
      def hit! : Nil
        @hits.add(1_i64)
      end

      # :nodoc:
      def miss! : Nil
        @misses.add(1_i64)
      end

      # :nodoc:
      def eviction! : Nil
        @evictions.add(1_i64)
      end

      # :nodoc:
      def unmap! : Nil
        @unmaps.add(1_i64)
      end

      # Total number of `mmap` cache hits.
      def hits : Int64
        @hits.get
      end

      # Total number of `mmap` cache misses resulting in a new `mmap(2)` call.
      def misses : Int64
        @misses.get
      end

      # Total number of `mmap` cache entries evicted due to `max_mmap_entries`.
      def evictions : Int64
        @evictions.get
      end

      # Total number of mappings released via `munmap(2)`.
      def unmaps : Int64
        @unmaps.get
      end
    end

    # Reference-counted read-only `PROT_READ | MAP_PRIVATE` memory mapping entry
    # cached by `LocalObjectStore` when `use_mmap: true`.
    class MmapEntry
      # Base pointer of the read-only mapped region.
      getter ptr : Pointer(UInt8)

      # Mapped file size in bytes.
      getter size : Int64

      # File modification timestamp in Unix nanoseconds at mapping time.
      getter mtime_ns : Int64

      # File inode number at mapping time.
      getter ino : UInt64

      # Current atomic reference count protecting the mapping from premature `munmap(2)`.
      getter ref_count : Atomic(Int32)

      @unmapped = Atomic(Bool).new(false)
      @last_access = Atomic(UInt64).new(0_u64)
      @stats : MmapStats?

      # Creates a new `MmapEntry` with an initial reference count of `1`.
      def initialize(
        @ptr : Pointer(UInt8),
        @size : Int64,
        @mtime_ns : Int64,
        @ino : UInt64,
        @stats : MmapStats? = nil,
      )
        @ref_count = Atomic(Int32).new(1)
      end

      # Updates the entry's monotonic LRU access sequence number.
      @[AlwaysInline]
      def touch(seq : UInt64) : Nil
        @last_access.set(seq, :relaxed)
      end

      # Returns the entry's last recorded LRU access sequence number.
      @[AlwaysInline]
      def last_access : UInt64
        @last_access.get(:relaxed)
      end

      # Increments the reference count and returns `self`.
      @[AlwaysInline]
      def retain : self
        @ref_count.add(1)
        self
      end

      # Decrements the reference count, calling `#unmap_once!` when the last
      # reference is released.
      def release : Nil
        if @ref_count.sub(1) == 1
          unmap_once!
        end
      end

      # Returns `true` if the underlying mapping has been unmapped.
      def unmapped? : Bool
        @unmapped.get
      end

      # Returns a zero-copy read-only `Bytes` view over the entire mapping.
      #
      # Raises `IO::Error` if already unmapped or `OverflowError` if `#size`
      # exceeds `Int32::MAX`.
      def to_slice : Bytes
        raise IO::Error.new("MmapEntry has already been unmapped") if @unmapped.get
        if @size > Int32::MAX.to_i64
          raise OverflowError.new("Mapped file size #{@size} exceeds Bytes maximum length")
        end
        @size == 0_i64 ? Bytes.empty : Bytes.new(@ptr, @size.to_i32)
      end

      # Returns a zero-copy read-only `Bytes` view covering `[offset, offset + length)`.
      #
      # Raises `IO::Error` if already unmapped or `ArgumentError` if out of bounds.
      def slice_at(offset : Int64, length : Int32) : Bytes
        raise IO::Error.new("MmapEntry has already been unmapped") if @unmapped.get
        if offset < 0_i64 || length < 0 || offset > @size || length.to_i64 > @size - offset
          raise ArgumentError.new(
            "Mapped slice [#{offset}, #{offset + length.to_i64}) out of bounds for size #{@size}"
          )
        end
        length == 0 ? Bytes.empty : Bytes.new(@ptr + offset, length)
      end

      # Idempotently unmaps the memory region via `munmap(2)`.
      def unmap_once! : Nil
        return if @unmapped.swap(true)
        {% if flag?(:unix) %}
          if !@ptr.null? && @size > 0_i64
            LibC.munmap(@ptr.as(Void*), @size.to_u64)
          end
        {% end %}
        @stats.try(&.unmap!)
      end

      # :nodoc:
      def finalize
        unmap_once!
      end
    end

    # Zero-copy seekable read-only `IO` backed by a retained `MmapEntry`.
    #
    # Returned by `LocalObjectStore#open_read_io` when `use_mmap: true` on Unix
    # for regular files meeting `min_mmap_size`. Supports direct `#slice_at` for
    # zero-allocation segment reads without `open`/`pread`/`close` syscalls or
    # buffer copies.
    class MmapReadIO < IO
      # Total size of the mapped file in bytes.
      getter size : Int64

      @entry : MmapEntry
      @pos : Int64 = 0_i64
      @closed = Atomic(Bool).new(false)

      # Wraps a retained *entry* in a seekable read-only `IO`.
      def initialize(@entry : MmapEntry)
        @size = @entry.size
      end

      # Returns the current read offset in bytes.
      def pos : Int64
        @pos
      end

      # Sets the read offset to *value* bytes from the start of the file.
      def pos=(value : Int) : Int64
        check_open
        target = value.to_i64
        raise ArgumentError.new("Negative pos: #{target}") if target < 0_i64
        @pos = target
      end

      # Moves the read offset by *offset* relative to *whence* and returns the
      # new position.
      def seek(offset : Int, whence : IO::Seek = IO::Seek::Set) : Int64
        check_open
        target = case whence
                 when IO::Seek::Set     then offset.to_i64
                 when IO::Seek::Current then @pos + offset.to_i64
                 when IO::Seek::End     then @size + offset.to_i64
                 else
                   raise ArgumentError.new("Unsupported IO::Seek whence: #{whence}")
                 end
        self.pos = target
      end

      # Resets the read position to `0` and returns `self`.
      def rewind : self
        check_open
        @pos = 0_i64
        self
      end

      # Advances the read position by *bytes_count* bytes.
      def skip(bytes_count : Int) : Nil
        check_open
        raise ArgumentError.new("Negative skip count: #{bytes_count}") if bytes_count < 0
        target = @pos + bytes_count.to_i64
        raise IO::EOFError.new if target > @size
        @pos = target
      end

      # Moves the read position to `#size` (EOF).
      def skip_to_end : Nil
        check_open
        @pos = @size
      end

      # Returns a zero-copy read-only `Bytes` slice covering
      # `[offset, offset + length)` directly into the mapped pages.
      #
      # The returned slice remains valid only until `#close` is called.
      def slice_at(offset : Int64, length : Int32) : Bytes
        check_open
        @entry.slice_at(offset, length)
      end

      # Reads and returns the next byte, or `nil` at EOF.
      def read_byte : UInt8?
        check_open
        return nil if @pos >= @size
        b = (@entry.ptr + @pos).value
        @pos += 1_i64
        b
      end

      # Copies up to `slice.size` bytes from the mapped region into *slice* and
      # returns the number of bytes read (`0` at EOF).
      def read(slice : Bytes) : Int32
        check_open
        return 0 if slice.empty? || @pos >= @size
        avail = @size - @pos
        n = Math.min(slice.size.to_i64, avail).to_i32
        return 0 if n <= 0
        Intrinsics.memcpy(slice.to_unsafe.as(Void*), (@entry.ptr + @pos).as(Void*), n.to_u64, false)
        @pos += n.to_i64
        n
      end

      # Always raises `IO::Error` because `MmapReadIO` is read-only.
      def write(slice : Bytes) : Nil
        raise IO::Error.new("MmapReadIO is read-only")
      end

      # Returns `true` if `#close` has been called.
      def closed? : Bool
        @closed.get
      end

      # Closes this `IO` and releases its reference to the underlying `MmapEntry`.
      def close : Nil
        return if @closed.swap(true)
        @entry.release
      end

      # :nodoc:
      def finalize
        close
      end
    end

    # Streaming temp-file-backed `MultipartUpload` for `LocalObjectStore`.
    #
    # Streams parts to a sibling temporary file and atomically renames it into
    # place (with optional `fsync` + parent-directory `fsync`) on `#complete`,
    # or deletes the temp file on `#abort` or error.
    class LocalMultipartUpload
      include MultipartUpload

      # Logical destination object path in the `LocalObjectStore`.
      getter path : String

      @store : LocalObjectStore
      @full_path : String
      @tmp_path : String
      @file : File
      @mutex = Sync::Mutex.new
      @closed = Atomic(Bool).new(false)

      # :nodoc:
      def initialize(@store : LocalObjectStore, @path : String, @full_path : String, @tmp_path : String, @file : File)
      end

      # Returns `true` if `#complete` or `#abort` has been called.
      def closed? : Bool
        @closed.get
      end

      # Appends *data* to the staged temporary file.
      def put_part(data : Bytes) : Nil
        @mutex.synchronize do
          raise IO::Error.new("LocalMultipartUpload for #{@path.inspect} is already closed") if @closed.get
          return if data.empty?
          @store.run_io { @file.write(data) }
        end
      end

      # Flushes (and `fsync`s when `durable: true`), closes, and atomically
      # renames the temporary file to the target path.
      def complete : Nil
        @mutex.synchronize do
          raise IO::Error.new("LocalMultipartUpload for #{@path.inspect} is already closed") if @closed.get
          @closed.set(true)
          @store.run_io do
            begin
              @file.flush
              @file.fsync if @store.durable?
              @file.close
              File.rename(@tmp_path, @full_path)
              @store.invalidate_mmap_full(@full_path)
              @store.fsync_parent_dir(@full_path)
            rescue ex
              @file.close unless @file.closed?
              File.delete?(@tmp_path)
              raise ex
            end
          end
        end
      end

      # Closes and deletes the staged temporary file.
      def abort : Nil
        @mutex.synchronize do
          return if @closed.get
          @closed.set(true)
          cleanup = -> do
            @file.close unless @file.closed?
            File.delete?(@tmp_path)
            nil
          end
          if @store.closed?
            cleanup.call
          else
            @store.run_io { cleanup.call }
          end
        end
      end
    end

    # Root directory for relative object paths (empty string allows direct paths).
    getter root : String

    # Whether mutating operations call `fsync` on written files and parent directories.
    getter? durable : Bool

    # Configured number of isolated I/O worker threads (`0` runs I/O inline).
    getter io_workers : Int32

    # Whether the Unix read-only `mmap` LRU cache is enabled.
    getter? use_mmap : Bool

    # Maximum number of file mappings retained in the `mmap` LRU cache.
    getter max_mmap_entries : Int32

    # Minimum file size in bytes eligible for `mmap` caching.
    getter min_mmap_size : Int64

    @canonical_root : String
    @canonical_root_prefix : String
    @cas_mutexes = StaticArray(Sync::Mutex, 64).new { Sync::Mutex.new }
    @mmap_lock = Sync::RWLock.new
    @mmap_cache = {} of String => MmapEntry
    @mmap_access_seq = Atomic(UInt64).new(0_u64)
    @mmap_stats = MmapStats.new

    {% if flag?(:execution_context) %}
      @io_jobs : Channel(Proc(Nil))? = nil
      @io_contexts : Array(Fiber::ExecutionContext::Isolated)? = nil
    {% end %}
    @closed = Atomic(Bool).new(false)

    # Creates a new `LocalObjectStore`.
    #
    # - *root*: optional root directory. When non-empty, all paths are resolved
    #   under *root* and `".."` traversal or escapes outside *root* raise
    #   `ArgumentError`.
    # - *durable*: when `true` (default), writes `fsync` both the temp file and
    #   its parent directory for crash safety. Set to `false` for ephemeral or
    #   scratch workloads.
    # - *io_workers*: number of `Fiber::ExecutionContext::Isolated` worker
    #   threads to offload blocking filesystem syscalls when compiled with
    #   `-Dexecution_context` (`0` runs I/O inline). Call `#close` to shut down
    #   workers cleanly.
    # - *io_queue_capacity*: bounded job queue capacity for the I/O worker pool.
    # - *use_mmap*: enables the Unix `PROT_READ | MAP_PRIVATE` LRU mapping cache
    #   for reads, `#get_range`, `#open_read_io`, `#with_mapped_slice`, and
    #   `#with_mapped_range`.
    # - *max_mmap_entries*: maximum cached file mappings in the `mmap` LRU cache.
    # - *min_mmap_size*: minimum file size in bytes eligible for `mmap` caching.
    #
    # Raises `ArgumentError` if *io_workers*, *max_mmap_entries*, or
    # *min_mmap_size* is negative, or if *io_queue_capacity* is not positive.
    def initialize(
      @root : String = "",
      @durable : Bool = true,
      @io_workers : Int32 = 0,
      io_queue_capacity : Int32 = DEFAULT_IO_QUEUE_CAPACITY,
      @use_mmap : Bool = false,
      @max_mmap_entries : Int32 = DEFAULT_MAX_MMAP_ENTRIES,
      @min_mmap_size : Int64 = DEFAULT_MIN_MMAP_SIZE,
    )
      raise ArgumentError.new("io_workers must be non-negative, got #{@io_workers}") if @io_workers < 0
      raise ArgumentError.new("io_queue_capacity must be positive, got #{io_queue_capacity}") if io_queue_capacity <= 0
      raise ArgumentError.new("max_mmap_entries must be non-negative, got #{@max_mmap_entries}") if @max_mmap_entries < 0
      raise ArgumentError.new("min_mmap_size must be non-negative, got #{@min_mmap_size}") if @min_mmap_size < 0_i64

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

    # Returns `true` when compiled with `-Dexecution_context`, `io_workers > 0`,
    # and the store has not been closed.
    def io_pool_active? : Bool
      {% if flag?(:execution_context) %}
        !@io_jobs.nil? && !@closed.get
      {% else %}
        false
      {% end %}
    end

    # Returns `true` if `#close` has been called.
    def closed? : Bool
      @closed.get
    end

    # Releases all cached `mmap` mappings and shuts down the isolated I/O worker
    # pool (if active).
    def close : Nil
      return if @closed.swap(true)
      clear_mmap_cache
      {% if flag?(:execution_context) %}
        @io_jobs.try(&.close)
      {% end %}
    end

    # :nodoc:
    def finalize
      unless @closed.swap(true)
        @mmap_cache.each_value(&.release)
        @mmap_cache.clear
      end
    end

    # Returns the number of entries currently held in the `mmap` LRU cache.
    def mmap_cache_size : Int32
      @mmap_lock.read { @mmap_cache.size }
    end

    # Returns total `mmap` cache hits.
    def mmap_hit_count : Int64
      @mmap_stats.hits
    end

    # Returns total `mmap` cache misses.
    def mmap_miss_count : Int64
      @mmap_stats.misses
    end

    # Returns total `mmap` cache evictions.
    def mmap_eviction_count : Int64
      @mmap_stats.evictions
    end

    # Returns total `munmap(2)` releases performed by the `mmap` cache.
    def mmap_unmap_count : Int64
      @mmap_stats.unmaps
    end

    # Removes any cached `mmap` entry for *path*.
    def invalidate(path : String) : Nil
      invalidate_mmap_full(resolve(path))
    end

    # Evicts and releases all entries currently in the `mmap` LRU cache.
    def clear_mmap_cache : Nil
      entries = @mmap_lock.write do
        vals = @mmap_cache.values
        @mmap_cache.clear
        vals
      end
      entries.each(&.release)
    end

    # :nodoc:
    protected def invalidate_mmap_full(full : String) : Nil
      return unless @use_mmap
      removed = @mmap_lock.write { @mmap_cache.delete(full) }
      removed.try(&.release)
    end

    # Resolves logical *path* against `#root`.
    #
    # Rejects null bytes, `".."` segments, and any path escaping `#root` with
    # `ArgumentError`. When `#root` is empty, returns *path* unchanged.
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

    # Reads the full contents of the file at *path*.
    #
    # Uses the cached `mmap` mapping when `use_mmap: true`, falling back to
    # standard file I/O. Raises `NotFoundError` if absent or a directory.
    def get(path : String) : Bytes
      full = resolve(path)
      run_io do
        read_full_unlocked(path, full)
      end
    end

    # Reads the file at *path*, returning `nil` if it does not exist.
    def get_if_exists(path : String) : Bytes?
      full = resolve(path)
      run_io do
        next nil unless File.file?(full)
        begin
          read_full_unlocked(path, full)
        rescue NotFoundError | File::NotFoundError
          nil
        end
      end
    end

    # Performs a conditional read of *path* checking `GetOptions#if_match` and
    # `GetOptions#if_none_match` against the file's stat-derived ETag.
    def get_opts(path : String, options : GetOptions) : Bytes
      full = resolve(path)
      run_io do
        if options.if_match || options.if_none_match
          meta = stat_meta_unlocked(path, full)
          if im = options.if_match
            unless ObjectStore.etag_matches?(meta.e_tag, im)
              raise PreconditionFailedError.new(
                "If-Match precondition failed for #{path.inspect}: expected #{im.inspect}, got #{meta.e_tag.inspect}"
              )
            end
          end
          if inm = options.if_none_match
            if ObjectStore.etag_matches?(meta.e_tag, inm)
              raise NotModifiedError.new("Object at #{path.inspect} matched If-None-Match #{inm.inspect}")
            end
          end
        end
        read_full_unlocked(path, full)
      end
    end

    # Reads up to *length* bytes starting at *offset* from *path*.
    #
    # Uses the `mmap` cache when `use_mmap: true`, or seeks and reads directly
    # from the file otherwise.
    def get_range(path : String, offset : Int64, length : Int64) : Bytes
      full = resolve(path)
      run_io do
        if @use_mmap
          mmap_get_range_unlocked(path, full, offset, length)
        else
          get_range_file_unlocked(path, full, offset, length)
        end
      end
    end

    # Reads a byte range using the read-only `mmap` LRU cache when `use_mmap: true`
    # on Unix (single `memcpy` from mapped pages, zero `open`/`pread`/`close`
    # syscalls), transparently falling back to regular file I/O for small or
    # unmappable files.
    def mmap_get_range(path : String, offset : Int64, length : Int64) : Bytes
      full = resolve(path)
      run_io do
        mmap_get_range_unlocked(path, full, offset, length)
      end
    end

    # Yields a read-only `Bytes` slice of the entire file at *path*.
    #
    # When `use_mmap: true` on Unix and the file meets `min_mmap_size` (and fits
    # in `Int32`), yields directly into the cached `PROT_READ | MAP_PRIVATE`
    # mapping with zero copies and retains a reference count for the duration of
    # the block. Do not retain the yielded slice past the end of the block.
    #
    # ```
    # store = ObjectStore::LocalObjectStore.new("/tmp/data", use_mmap: true)
    # first_byte = store.with_mapped_slice("payload.bin") { |slice| slice[0]? }
    # ```
    def with_mapped_slice(path : String, & : Bytes -> T) : T forall T
      full = resolve(path)
      if @use_mmap
        entry = run_io { acquire_mmap_entry(full, path) }
        if entry
          if entry.size <= Int32::MAX.to_i64
            begin
              return yield entry.to_slice
            ensure
              entry.release
            end
          else
            entry.release
          end
        end
      end
      yield get(path)
    end

    # Zero-copy range variant of `#with_mapped_slice`: yields a read-only `Bytes`
    # slice covering `[offset, offset + length)` directly from the cached
    # mapping when `use_mmap: true`, or falls back to `#get_range`.
    #
    # Do not retain the yielded slice past the end of the block.
    def with_mapped_range(path : String, offset : Int64, length : Int64, & : Bytes -> T) : T forall T
      full = resolve(path)
      if @use_mmap
        entry = run_io { acquire_mmap_entry(full, path) }
        if entry
          begin
            if length <= 0_i64
              return yield Bytes.empty
            end
            start = offset < 0_i64 ? 0_i64 : offset
            if start >= entry.size
              return yield Bytes.empty
            end
            actual_len = Math.min(Math.min(length, entry.size - start), Int32::MAX.to_i64).to_i32
            return yield entry.slice_at(start, actual_len)
          ensure
            entry.release
          end
        end
      end
      yield get_range(path, offset, length)
    end

    # Returns the byte length of *path* via `File.size`, raising `NotFoundError`
    # if absent.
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

    # Returns `ObjectMeta` populated from `stat(2)` (including `size`,
    # `last_modified`, and an `e_tag` formatted as `"<inode>-<mtime_ns>-<size>"`).
    def head(path : String) : ObjectMeta
      full = resolve(path)
      run_io { stat_meta_unlocked(path, full) }
    end

    # Opens *path* for reading, yields the `IO` (`MmapReadIO` when `use_mmap: true`
    # and eligible, otherwise `File`), and closes it when the block exits.
    def open_read(path : String, &)
      file = open_read_io(path)
      begin
        yield file
      ensure
        file.close
      end
    end

    # Opens a seekable read-only `IO` for *path* (`MmapReadIO` when
    # `use_mmap: true` on Unix and eligible, otherwise `File`).
    #
    # The caller must call `#close` on the returned `IO`.
    def open_read_io(path : String) : IO
      full = resolve(path)
      run_io do
        if @use_mmap
          if entry = acquire_mmap_entry(full, path)
            next MmapReadIO.new(entry)
          end
        end
        begin
          File.open(full, "rb")
        rescue File::NotFoundError
          raise NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
        end
      end
    end

    # Atomic durable write: writes to a sibling temp file, optionally calls
    # `fsync` (enabled by default), closes, atomically renames into place,
    # invalidates any cached `mmap` entry, and `fsync`s the parent directory.
    def put(path : String, data : Bytes) : Nil
      full = resolve(path)
      run_io do
        put_atomic_unlocked(full, data)
      end
    end

    # Atomic create-if-absent write.
    #
    # Writes and `fsync`s a sibling temp file, then atomically publishes it via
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

    # Performs a conditional write (`PutMode::Overwrite`, `PutMode::Create`, or
    # `PutMode.update(e_tag)`) using atomic temp+rename and per-path striped
    # locking for ETag compare-and-swap updates.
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
        run_io do
          ensure_parent_dir(full)
          tmp = "#{full}.tmp.#{Random::Secure.hex(6)}"
          begin
            File.open(tmp, "wb") do |f|
              f.write(data) unless data.empty?
              f.flush
              f.fsync if @durable
            end
            cas_mutex_for(full).synchronize do
              meta = begin
                stat_meta_unlocked(path, full)
              rescue NotFoundError
                raise PreconditionFailedError.new("Object not found for conditional update in LocalObjectStore: #{path.inspect}")
              end
              unless ObjectStore.etag_matches?(meta.e_tag, expected)
                raise PreconditionFailedError.new(
                  "ETag mismatch in LocalObjectStore for #{path.inspect}: expected #{expected.inspect}, got #{meta.e_tag.inspect}"
                )
              end
              File.rename(tmp, full)
              invalidate_mmap_full(full)
              fsync_parent_dir(full)
              stat_meta_unlocked(path, full)
            end
          rescue ex
            File.delete?(tmp)
            raise ex
          end
        end
      else
        raise ArgumentError.new("Unsupported PutMode: #{mode.kind}")
      end
    end

    # Streams writes into a sibling temporary file, atomically renaming it to
    # *path* (with optional `fsync` + parent-dir `fsync`) on normal block exit,
    # or deleting the temp file if the block raises.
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
          invalidate_mmap_full(full)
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

    # Starts a streaming temp-file-backed `LocalMultipartUpload` for *path*.
    def put_multipart(path : String) : MultipartUpload
      full = resolve(path)
      tmp = "#{full}.tmp.#{Random::Secure.hex(6)}"
      file = run_io do
        ensure_parent_dir(full)
        File.open(tmp, "wb")
      end
      LocalMultipartUpload.new(self, path, full, tmp, file)
    end

    # Atomically renames *from* to *to* using `File.rename`, invalidating cached
    # `mmap` entries and `fsync`ing affected parent directories when `durable: true`.
    def rename(from : String, to : String) : Nil
      from_full = resolve(from)
      to_full = resolve(to)
      run_io do
        unless File.exists?(from_full) && !File.directory?(from_full)
          raise NotFoundError.new("Object not found in LocalObjectStore: #{from.inspect}")
        end
        unless from_full == to_full
          ensure_parent_dir(to_full)
          begin
            File.rename(from_full, to_full)
          rescue File::NotFoundError
            raise NotFoundError.new("Object not found in LocalObjectStore: #{from.inspect}")
          end
          invalidate_mmap_full(from_full)
          invalidate_mmap_full(to_full)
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

    # Lists immediate child files and subdirectories under *prefix* without
    # recursing into nested directories.
    def list_with_delimiter(prefix : String = "") : ListResult
      resolved = resolve(prefix)
      run_io do
        objects = [] of ObjectMeta
        common_prefixes = [] of String

        dir_fs = ""
        dir_rel = ""
        rel_prefix = ""

        if @canonical_root.empty?
          rel_prefix = prefix
          if prefix.empty?
            dir_fs = "."
            dir_rel = ""
          elsif prefix.ends_with?('/')
            dir_fs = prefix.rstrip('/')
            dir_rel = dir_fs
          else
            dir_fs = File.dirname(prefix)
            dir_rel = dir_fs == "." ? "" : dir_fs
          end
        else
          rel_prefix = if prefix.empty? || resolved == @canonical_root
                         ""
                       else
                         rel = resolved[@canonical_root_prefix.size..].rstrip('/')
                         prefix.ends_with?('/') && !rel.empty? ? "#{rel}/" : rel
                       end

          if rel_prefix.empty?
            dir_fs = @canonical_root
            dir_rel = ""
          elsif rel_prefix.ends_with?('/')
            dir_fs = resolved
            dir_rel = rel_prefix.rstrip('/')
          else
            dir_fs = File.dirname(resolved)
            dir_rel = if dir_fs == @canonical_root
                        ""
                      elsif dir_fs.starts_with?(@canonical_root_prefix)
                        dir_fs[@canonical_root_prefix.size..]
                      else
                        ""
                      end
          end
        end

        if Dir.exists?(dir_fs)
          begin
            Dir.each_child(dir_fs) do |child|
              next if child.includes?(".tmp.")
              child_fs = File.join(dir_fs, child)
              child_rel = dir_rel.empty? ? child : "#{dir_rel}/#{child}"
              if File.directory?(child_fs)
                prefix_entry = "#{child_rel}/"
                if rel_prefix.empty? || prefix_entry.starts_with?(rel_prefix)
                  common_prefixes << prefix_entry
                end
              else
                if rel_prefix.empty? || child_rel.starts_with?(rel_prefix)
                  begin
                    objects << stat_meta_unlocked(child_rel, child_fs)
                  rescue NotFoundError
                  end
                end
              end
            end
          rescue File::NotFoundError
            # Directory removed concurrently during listing
          end
        end

        objects.sort_by!(&.path)
        common_prefixes.sort!
        ListResult.new(objects: objects, common_prefixes: common_prefixes)
      end
    end

    # Returns `true` if *path* exists and is not a directory.
    def exists?(path : String) : Bool
      full = resolve(path)
      run_io { File.exists?(full) && !File.directory?(full) }
    end

    # Deletes the file at *path* (if present), invalidates its `mmap` cache
    # entry, and `fsync`s the parent directory when `durable: true`.
    def delete(path : String) : Nil
      full = resolve(path)
      run_io do
        deleted = File.delete?(full)
        invalidate_mmap_full(full)
        fsync_parent_dir(full) if deleted
        nil
      end
    end

    # :nodoc:
    protected def fsync_parent_dir(full_path : String) : Nil
      fsync_dir(File.dirname(full_path))
    end

    private def cas_mutex_for(full : String) : Sync::Mutex
      @cas_mutexes[(full.hash & (CAS_LOCK_STRIPES - 1).to_u64).to_i32]
    end

    private def fsync_dir(dir_path : String) : Nil
      return unless @durable
      {% if flag?(:unix) %}
        dir = dir_path.empty? ? "." : dir_path
        fd = LibC.open(dir, LibC::O_RDONLY | O_CLOEXEC_FLAG)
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
        invalidate_mmap_full(full)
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
          invalidate_mmap_full(full)
          fsync_parent_dir(full)
          true
        rescue File::AlreadyExistsError
          false
        rescue ex : File::Error
          unsupported_link = {% if flag?(:unix) %} ex.os_error.in?(Errno::EPERM, Errno::EOPNOTSUPP) {% else %} true {% end %}
          if unsupported_link
            created = put_if_absent_excl(full, data)
            if created
              invalidate_mmap_full(full)
              fsync_parent_dir(full)
            end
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
      {% if flag?(:unix) %}
        if LibC.stat(full, out st) != 0
          errno = Errno.value
          if errno == Errno::ENOENT || errno == Errno::ENOTDIR
            raise NotFoundError.new("Object not found in LocalObjectStore: #{logical_path.inspect}")
          end
          raise File::Error.from_os_error("Unable to stat file", errno, file: full)
        end
        if (st.st_mode & LibC::S_IFMT) == LibC::S_IFDIR
          raise NotFoundError.new("Object not found in LocalObjectStore (is a directory): #{logical_path.inspect}")
        end
        size = st.st_size.to_i64
        inode = st.st_ino.to_u64
        mtime_ns = stat_mtime_ns(st)
        {% if flag?(:darwin) %}
          mtime = Time.unix(st.st_mtimespec.tv_sec.to_i64) + st.st_mtimespec.tv_nsec.to_i64.nanoseconds
        {% else %}
          mtime = Time.unix(st.st_mtim.tv_sec.to_i64) + st.st_mtim.tv_nsec.to_i64.nanoseconds
        {% end %}
        etag = "\"#{inode}-#{mtime_ns}-#{size}\""
        ObjectMeta.new(
          path: logical_path,
          size: size,
          last_modified: mtime,
          e_tag: etag,
          version: nil,
        )
      {% else %}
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
        etag = "\"0-#{mtime.to_unix_ns}-#{size}\""
        ObjectMeta.new(
          path: logical_path,
          size: size,
          last_modified: mtime,
          e_tag: etag,
          version: nil,
        )
      {% end %}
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

    # :nodoc:
    protected def run_io(&block : -> T) : T forall T
      {% if flag?(:execution_context) %}
        if jobs = @io_jobs
          raise IO::Error.new("LocalObjectStore is closed") if @closed.get
          ch = Channel(T | Exception).new(1)
          begin
            jobs.send(-> do
              begin
                ch.send(block.call)
              rescue ex
                ch.send(ex)
              end
            end)
          rescue Channel::ClosedError
            raise IO::Error.new("LocalObjectStore is closed")
          end
          res = ch.receive
          raise res if res.is_a?(Exception)
          return res
        end
      {% end %}
      block.call
    end

    private def read_full_unlocked(logical_path : String, full : String) : Bytes
      if @use_mmap
        if entry = acquire_mmap_entry(full, logical_path)
          begin
            if entry.size <= Int32::MAX.to_i64
              sz = entry.size.to_i32
              return Bytes.empty if sz == 0
              result = Bytes.new(sz)
              Intrinsics.memcpy(result.to_unsafe.as(Void*), entry.ptr.as(Void*), sz.to_u64, false)
              return result
            end
          ensure
            entry.release
          end
        end
      end
      begin
        File.open(full, "rb") do |f|
          if f.info.directory?
            raise NotFoundError.new("Object not found in LocalObjectStore (is a directory): #{logical_path.inspect}")
          end
          sz = f.size.to_i64
          if sz > 0_i64 && sz <= Int32::MAX.to_i64
            buf = Bytes.new(sz.to_i32)
            total = 0
            while total < buf.size
              n = f.read(buf[total..])
              break if n == 0
              total += n
            end
            if total == buf.size
              extra = f.getb_to_end
              if extra.empty?
                buf
              else
                combined = Bytes.new(buf.size + extra.size)
                buf.copy_to(combined)
                extra.copy_to(combined + buf.size)
                combined
              end
            else
              buf[0, total]
            end
          else
            f.getb_to_end
          end
        end
      rescue File::NotFoundError
        raise NotFoundError.new("Object not found in LocalObjectStore: #{logical_path.inspect}")
      end
    end

    private def mmap_get_range_unlocked(logical_path : String, full : String, offset : Int64, length : Int64) : Bytes
      if @use_mmap
        if entry = acquire_mmap_entry(full, logical_path)
          begin
            return Bytes.empty if length <= 0_i64
            start = offset < 0_i64 ? 0_i64 : offset
            return Bytes.empty if start >= entry.size
            actual_len = Math.min(Math.min(length, entry.size - start), Int32::MAX.to_i64).to_i32
            return Bytes.empty if actual_len <= 0
            result = Bytes.new(actual_len)
            Intrinsics.memcpy(result.to_unsafe.as(Void*), (entry.ptr + start).as(Void*), actual_len.to_u64, false)
            return result
          ensure
            entry.release
          end
        end
      end
      get_range_file_unlocked(logical_path, full, offset, length)
    end

    private def get_range_file_unlocked(logical_path : String, full : String, offset : Int64, length : Int64) : Bytes
      begin
        File.open(full, "rb") do |f|
          if f.info.directory?
            raise NotFoundError.new("Object not found in LocalObjectStore (is a directory): #{logical_path.inspect}")
          end
          return Bytes.empty if length <= 0_i64
          total = f.size.to_i64
          start = offset < 0_i64 ? 0_i64 : offset
          return Bytes.empty if start >= total
          actual_len = Math.min(Math.min(length, total - start), Int32::MAX.to_i64).to_i32
          result = Bytes.new(actual_len)
          f.seek(start, IO::Seek::Set)
          f.read_fully(result)
          result
        end
      rescue File::NotFoundError
        raise NotFoundError.new("Object not found in LocalObjectStore: #{logical_path.inspect}")
      end
    end

    {% if flag?(:unix) %}
      @[AlwaysInline]
      private def stat_mtime_ns(st : LibC::Stat) : Int64
        {% if flag?(:darwin) %}
          st.st_mtimespec.tv_sec.to_i64 * 1_000_000_000_i64 + st.st_mtimespec.tv_nsec.to_i64
        {% else %}
          st.st_mtim.tv_sec.to_i64 * 1_000_000_000_i64 + st.st_mtim.tv_nsec.to_i64
        {% end %}
      end
    {% end %}

    @[AlwaysInline]
    private def next_mmap_access_seq : UInt64
      @mmap_access_seq.add(1_u64, :relaxed) &+ 1_u64
    end

    private def evict_lru_mmap_locked(to_release : Array(MmapEntry)) : Nil
      while @mmap_cache.size >= @max_mmap_entries
        lru_key : String? = nil
        lru_seq = UInt64::MAX
        @mmap_cache.each do |k, v|
          seq = v.last_access
          if lru_key.nil? || seq < lru_seq
            lru_key = k
            lru_seq = seq
          end
        end
        break unless key = lru_key
        if ev = @mmap_cache.delete(key)
          to_release << ev
          @mmap_stats.eviction!
        end
      end
    end

    # Acquires a retained `MmapEntry` from the bounded LRU cache if `use_mmap: true`,
    # verifying `(ino, size, mtime_ns)` against `stat(2)` so externally or internally
    # overwritten/replaced files are never served stale. Returns `nil` when the file
    # is below `min_mmap_size`, empty, non-regular, or on non-Unix platforms.
    # Caller MUST call `entry.release` when done!
    private def acquire_mmap_entry(full : String, logical_path : String) : MmapEntry?
      {% if flag?(:unix) %}
        return nil unless @use_mmap && @max_mmap_entries > 0 && !@closed.get

        if LibC.stat(full, out st) != 0
          errno = Errno.value
          invalidate_mmap_full(full)
          if errno == Errno::ENOENT || errno == Errno::ENOTDIR
            raise NotFoundError.new("Object not found in LocalObjectStore: #{logical_path.inspect}")
          end
          return nil
        end

        mode = st.st_mode & LibC::S_IFMT
        if mode == LibC::S_IFDIR
          invalidate_mmap_full(full)
          raise NotFoundError.new("Object not found in LocalObjectStore (is a directory): #{logical_path.inspect}")
        end
        return nil unless mode == LibC::S_IFREG

        size = st.st_size.to_i64
        if size <= 0_i64 || size < @min_mmap_size
          invalidate_mmap_full(full)
          return nil
        end

        ino = st.st_ino.to_u64
        mtime_ns = stat_mtime_ns(st)

        hit : MmapEntry? = nil
        saw_stale = false
        @mmap_lock.read do
          if cached = @mmap_cache[full]?
            if cached.ino == ino && cached.size == size && cached.mtime_ns == mtime_ns
              cached.touch(next_mmap_access_seq)
              cached.retain
              hit = cached
            else
              saw_stale = true
            end
          end
        end

        if h = hit
          @mmap_stats.hit!
          return h
        end

        if saw_stale
          stale = @mmap_lock.write do
            if (cur = @mmap_cache[full]?) && !(cur.ino == ino && cur.size == size && cur.mtime_ns == mtime_ns)
              @mmap_cache.delete(full)
            end
          end
          stale.try(&.release)
        end

        # Cache miss: open + fstat + mmap outside @mmap_lock to avoid blocking other fibers.
        fd = LibC.open(full, LibC::O_RDONLY | O_CLOEXEC_FLAG)
        if fd < 0
          errno = Errno.value
          if errno == Errno::ENOENT || errno == Errno::ENOTDIR
            raise NotFoundError.new("Object not found in LocalObjectStore: #{logical_path.inspect}")
          end
          return nil
        end

        new_entry : MmapEntry? = nil
        begin
          return nil if LibC.fstat(fd, out fst) != 0
          fmode = fst.st_mode & LibC::S_IFMT
          return nil unless fmode == LibC::S_IFREG
          fsize = fst.st_size.to_i64
          return nil if fsize <= 0_i64 || fsize < @min_mmap_size

          mapped = LibC.mmap(
            Pointer(Void).null,
            fsize.to_u64,
            LibC::PROT_READ,
            LibC::MAP_PRIVATE,
            fd,
            0,
          )
          return nil if mapped == LibC::MAP_FAILED

          new_entry = MmapEntry.new(
            mapped.as(Pointer(UInt8)),
            fsize,
            stat_mtime_ns(fst),
            fst.st_ino.to_u64,
            @mmap_stats,
          )
        ensure
          LibC.close(fd)
        end

        entry = new_entry || return nil
        @mmap_stats.miss!

        to_release = [] of MmapEntry
        returned_entry : MmapEntry = entry
        @mmap_lock.write do
          if @closed.get
            # Store closed while we were mapping; return directly without caching.
            returned_entry = entry
          elsif existing = @mmap_cache[full]?
            if existing.ino == entry.ino && existing.size == entry.size && existing.mtime_ns == entry.mtime_ns
              existing.touch(next_mmap_access_seq)
              existing.retain
              to_release << entry
              returned_entry = existing
            else
              @mmap_cache.delete(full)
              to_release << existing
              evict_lru_mmap_locked(to_release)
              entry.touch(next_mmap_access_seq)
              @mmap_cache[full] = entry
              entry.retain # 1 ref for cache, 1 ref for caller
              returned_entry = entry
            end
          else
            evict_lru_mmap_locked(to_release)
            entry.touch(next_mmap_access_seq)
            @mmap_cache[full] = entry
            entry.retain # 1 ref for cache, 1 ref for caller
            returned_entry = entry
          end
        end

        to_release.each(&.release)
        returned_entry
      {% else %}
        nil
      {% end %}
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
      {% if flag?(:unix) %}
        fd = LibC.open(full, LibC::O_WRONLY | LibC::O_CREAT | LibC::O_EXCL | O_CLOEXEC_FLAG, 0o644)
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
      {% else %}
        raise NotImplementedError.new("O_EXCL fallback is only supported on Unix platforms")
      {% end %}
    end
  end

  # Short alias for `LocalObjectStore`.
  alias Local = LocalObjectStore
end
