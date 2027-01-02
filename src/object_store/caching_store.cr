require "digest/sha256"
require "file_utils"
require "random/secure"
require "sync"
require "wait_group"
require "./store"
require "./range_read_io"

module ObjectStore
  # Shared, thread-safe two-tier (RAM + optional local disk) caching
  # `ObjectStore` wrapper (also aliased as `ObjectStore::Caching`).
  #
  # Designed to wrap remote or high-latency stores (e.g., `HttpObjectStore`,
  # S3, GCS, Azure) and be shared across concurrent readers and `RangeReadIO`
  # instances so closing a reader does not discard hot file footers, frequently
  # read byte ranges, small metadata/index objects, or `head`/`head_size`
  # metadata.
  #
  # Caches three categories of data:
  # 1. Object size and metadata (`#head_size`, `#head`) in bounded LRU caches
  #    (`max_head_entries`), eliminating repeated `HEAD` RPCs.
  # 2. Whole small objects (`#get` / `#get_if_exists` up to
  #    `max_object_cache_bytes`) with configurable `metadata_ttl` for mutable
  #    paths (e.g., `latest.json`, watermarks) and permanent caching for
  #    immutable objects.
  # 3. Aligned byte ranges (`#get_range` split into `block_size` blocks,
  #    default 256 KiB) in an in-memory LRU (`max_memory_bytes`) and an optional
  #    persistent local disk cache (`disk_cache_dir`, `max_disk_bytes`) using
  #    deterministic SHA-256 keys, atomic temp+rename writes, warm-start
  #    discovery, bounded open-FD pooling (`max_open_disk_fds`), single-flight
  #    request deduplication, and write-through invalidation.
  #
  # ```
  # remote = ObjectStore::HttpObjectStore.new("https://datasets.example.com")
  # store = ObjectStore::CachingObjectStore.new(
  #   inner: remote,
  #   max_memory_bytes: 128_i64 * 1024 * 1024,     # 128 MiB RAM LRU
  #   max_object_cache_bytes: 4_i64 * 1024 * 1024, # cache whole objects <= 4 MiB
  #   block_size: 256 * 1024,                      # 256 KiB aligned range blocks
  #   disk_cache_dir: "/tmp/object-store-cache",
  #   max_disk_bytes: 2_i64 * 1024 * 1024 * 1024, # 2 GiB disk LRU
  #   metadata_ttl: 5.seconds,
  #   mutable_path_matcher: ->(path : String) { path.ends_with?("/manifest.json") },
  #   never_cache_matcher: ->(path : String) { path.starts_with?("ephemeral/") },
  # )
  #
  # begin
  #   slice = store.get_range("2026/archive.bin", offset: 0_i64, length: 4096_i64)
  #   puts "hits=#{store.cache_hits} misses=#{store.cache_misses} disk_hits=#{store.disk_hits}"
  # ensure
  #   store.close
  # end
  # ```
  class CachingObjectStore
    include ObjectStore

    # Default aligned byte-range block size (256 KiB).
    DEFAULT_BLOCK_SIZE = 256 * 1024 # 256 KiB

    # Default in-memory LRU capacity in bytes (256 MiB).
    DEFAULT_MAX_MEMORY_BYTES = 256_i64 * 1024 * 1024 # 256 MiB

    # Default maximum whole-object size eligible for whole-object caching (4 MiB).
    DEFAULT_MAX_OBJECT_CACHE_BYTES = 4_i64 * 1024 * 1024 # 4 MiB

    # Default on-disk LRU cache capacity in bytes (4 GiB).
    DEFAULT_MAX_DISK_BYTES = 4_i64 * 1024 * 1024 * 1024 # 4 GiB

    # Default maximum entries in the `#head` and `#head_size` LRU caches.
    DEFAULT_MAX_HEAD_ENTRIES = 16_384

    # Default TTL for cached mutable metadata paths (2 seconds).
    DEFAULT_METADATA_TTL = 2.seconds

    # Default maximum open file descriptors kept cached for disk-cache `pread(2)` reads.
    DEFAULT_MAX_OPEN_DISK_FDS = 128

    private WHOLE_OBJECT_BLOCK_IDX = -1_i64
    private MUTATION_EPOCH_STRIPES =    256

    private alias EpochSnapshot = {UInt64, UInt64}
    private record MemKey, path : String, block_idx : Int64
    private record HeadEntry, size : Int64, expires_at : Time::Instant?
    private record MetaEntry, meta : ObjectMeta, expires_at : Time::Instant?

    private class CachingMultipartUpload
      include MultipartUpload

      @inner : MultipartUpload
      @cache : CachingObjectStore
      @path : String

      def initialize(@inner : MultipartUpload, @cache : CachingObjectStore, @path : String)
      end

      def put_part(data : Bytes) : Nil
        @inner.put_part(data)
      end

      def complete : Nil
        @inner.complete
      ensure
        @cache.invalidate(@path)
      end

      def abort : Nil
        @inner.abort
      end

      def closed? : Bool
        @inner.closed?
      end
    end

    private class MemNode
      property path : String
      property block_idx : Int64
      property data : Bytes
      property expires_at : Time::Instant?
      property prev : MemNode? = nil
      property next : MemNode? = nil

      def initialize(@path : String, @block_idx : Int64, @data : Bytes, @expires_at : Time::Instant?)
      end
    end

    private class DiskNode
      property disk_key : String
      property path_hash : String
      property path : String?
      property block_idx : Int64?
      property disk_path : String
      property size : Int64
      property prev : DiskNode? = nil
      property next : DiskNode? = nil
      property fd : Int32 = -1
      property fd_readers : Int32 = 0
      property fd_closing : Bool = false
      property fd_prev : DiskNode? = nil
      property fd_next : DiskNode? = nil

      def initialize(
        @disk_key : String,
        @path_hash : String,
        @path : String?,
        @block_idx : Int64?,
        @disk_path : String,
        @size : Int64,
      )
      end
    end

    private class EpochStripe
      @epoch = Atomic(UInt64).new(0_u64)

      @[AlwaysInline]
      def get : UInt64
        @epoch.get(:acquire)
      end

      @[AlwaysInline]
      def bump : UInt64
        @epoch.add(1_u64)
      end
    end

    private class InFlightBlock
      @wg = WaitGroup.new(1)
      @completed = Atomic(Bool).new(false)
      @data : Bytes? = nil
      @error : Exception? = nil

      def wait : Bytes
        @wg.wait
        if err = @error
          raise err
        end
        @data.not_nil!
      end

      def finish(data : Bytes) : Nil
        return if @completed.swap(true)
        @data = data
        @wg.done
      end

      def fail(ex : Exception) : Nil
        return if @completed.swap(true)
        @error = ex
        @wg.done
      end
    end

    # Underlying `ObjectStore` wrapped by this cache.
    getter inner : ObjectStore

    # Aligned block size in bytes used for range caching.
    getter block_size : Int32

    # Maximum RAM budget in bytes for cached blocks and whole objects.
    getter max_memory_bytes : Int64

    # Maximum byte size of a single whole object cached by `#get` / `#get_if_exists`.
    getter max_object_cache_bytes : Int64

    # Optional local directory for the tier-2 disk cache (`nil` disables disk caching).
    getter disk_cache_dir : String?

    # Maximum disk budget in bytes for the tier-2 disk cache.
    getter max_disk_bytes : Int64

    # Maximum entries cached for `#head_size` and `#head`.
    getter max_head_entries : Int32

    # Maximum number of open disk-cache file descriptors retained for fast `pread(2)`.
    getter max_open_disk_fds : Int32

    # Time-to-live applied to mutable paths matched by `#mutable_path?`.
    getter metadata_ttl : Time::Span

    # Custom predicate identifying paths that must bypass all cache layers.
    getter never_cache_matcher : Proc(String, Bool)?

    # Whether returned `Bytes` slices are defensively copied from RAM cache buffers.
    getter? copy_on_read : Bool

    @mutable_path_matcher : Proc(String, Bool)?
    @mutex = Sync::Mutex.new
    @mutation_epochs = StaticArray(EpochStripe, 256).new { EpochStripe.new }
    @clear_epoch = Atomic(UInt64).new(0_u64)
    @head_cache = Hash(String, HeadEntry).new
    @meta_cache = Hash(String, MetaEntry).new

    @mem_by_path = Hash(String, Hash(Int64, MemNode)).new
    @last_mem_path : String? = nil
    @last_mem_map : Hash(Int64, MemNode)? = nil
    @mem_head : MemNode? = nil
    @mem_tail : MemNode? = nil
    @whole_object_count = 0
    @in_flight_blocks = Hash(MemKey, InFlightBlock).new
    @memory_used_bytes = 0_i64

    @disk_entries = Hash(String, DiskNode).new
    @disk_by_path = Hash(String, Hash(Int64, DiskNode)).new
    @unmapped_by_path_hash = Hash(String, Hash(String, DiskNode)).new
    @last_disk_path : String? = nil
    @last_disk_map : Hash(Int64, DiskNode)? = nil
    @disk_head : DiskNode? = nil
    @disk_tail : DiskNode? = nil
    @unmapped_disk_entries = 0
    @disk_used_bytes = 0_i64
    @unlink_seq = 0_u64

    @fd_head : DiskNode? = nil
    @fd_tail : DiskNode? = nil
    @open_fd_count = 0

    @cache_hits = Atomic(Int64).new(0_i64)
    @cache_misses = Atomic(Int64).new(0_i64)
    @disk_hits = Atomic(Int64).new(0_i64)
    @evictions = Atomic(Int64).new(0_i64)

    # Creates a `CachingObjectStore` wrapping *inner*.
    #
    # - *max_memory_bytes*: RAM LRU budget (`0` disables RAM caching).
    # - *max_object_cache_bytes*: maximum whole-object size cached by `#get` / `#get_if_exists`.
    # - *block_size*: aligned block size in bytes for `#get_range` caching.
    # - *disk_cache_dir*: optional local directory enabling the tier-2 disk cache
    #   (existing `.bin` entries are discovered on startup for warm starts).
    # - *max_disk_bytes*: on-disk LRU budget (`0` disables disk caching).
    # - *max_head_entries*: maximum cached entries for `#head_size` and `#head`.
    # - *metadata_ttl*: TTL for mutable paths (`<= 0` disables caching mutable paths).
    # - *mutable_path_matcher*: optional predicate overriding built-in mutable path rules.
    # - *never_cache_matcher*: optional predicate overriding built-in never-cache rules.
    # - *copy_on_read*: when `true` (default), copies slices out of RAM cache buffers
    #   so caller mutations cannot corrupt cached data. Set `false` only if callers
    #   treat returned `Bytes` strictly as read-only.
    # - *max_open_disk_fds*: maximum open disk-cache file descriptors kept pooled.
    #
    # Raises `ArgumentError` if *block_size* is non-positive or any capacity
    # limit is negative.
    def initialize(
      @inner : ObjectStore,
      @max_memory_bytes : Int64 = DEFAULT_MAX_MEMORY_BYTES,
      @max_object_cache_bytes : Int64 = DEFAULT_MAX_OBJECT_CACHE_BYTES,
      @block_size : Int32 = DEFAULT_BLOCK_SIZE,
      @disk_cache_dir : String? = nil,
      @max_disk_bytes : Int64 = DEFAULT_MAX_DISK_BYTES,
      @max_head_entries : Int32 = DEFAULT_MAX_HEAD_ENTRIES,
      @metadata_ttl : Time::Span = DEFAULT_METADATA_TTL,
      @mutable_path_matcher : Proc(String, Bool)? = nil,
      @never_cache_matcher : Proc(String, Bool)? = nil,
      @copy_on_read : Bool = true,
      @max_open_disk_fds : Int32 = DEFAULT_MAX_OPEN_DISK_FDS,
    )
      raise ArgumentError.new("block_size must be positive, got #{@block_size}") if @block_size <= 0
      raise ArgumentError.new("max_memory_bytes must be non-negative, got #{@max_memory_bytes}") if @max_memory_bytes < 0_i64
      raise ArgumentError.new("max_object_cache_bytes must be non-negative, got #{@max_object_cache_bytes}") if @max_object_cache_bytes < 0_i64
      raise ArgumentError.new("max_disk_bytes must be non-negative, got #{@max_disk_bytes}") if @max_disk_bytes < 0_i64
      raise ArgumentError.new("max_head_entries must be non-negative, got #{@max_head_entries}") if @max_head_entries < 0
      raise ArgumentError.new("max_open_disk_fds must be non-negative, got #{@max_open_disk_fds}") if @max_open_disk_fds < 0

      if dir = @disk_cache_dir
        init_disk_cache(dir)
      end
    end

    # Closes all cached disk-cache file descriptors immediately without deleting
    # on-disk cache files (preserving warm-start across restarts).
    def close : Nil
      fds_to_close = [] of Int32
      @mutex.synchronize do
        while node = @fd_head
          close_disk_node_fd_locked(node, fds_to_close)
        end
      end
      fds_to_close.each { |fd| close_fd(fd) }
    end

    # Returns the number of currently cached open file descriptors for the disk cache.
    def open_fd_count : Int32
      @mutex.synchronize { @open_fd_count }
    end

    # :nodoc:
    def finalize
      node = @fd_head
      while node
        fd = node.fd
        node.fd = -1
        close_fd(fd) if fd >= 0
        node = node.fd_next
      end
      @fd_head = nil
      @fd_tail = nil
      @open_fd_count = 0
    end

    # Total cache hits across RAM, disk, `#head_size`, and `#head` (including
    # coalesced single-flight follower reads).
    def cache_hits : Int64
      @cache_hits.get
    end

    # Total cache misses forwarded to `#inner`.
    def cache_misses : Int64
      @cache_misses.get
    end

    # Total reads served from the tier-2 local disk cache.
    def disk_hits : Int64
      @disk_hits.get
    end

    # Total LRU evictions across RAM, disk, and head/metadata caches.
    def evictions : Int64
      @evictions.get
    end

    # Current RAM usage in bytes across cached blocks and whole objects.
    def memory_used_bytes : Int64
      @mutex.synchronize { @memory_used_bytes }
    end

    # Current disk usage in bytes tracked by the tier-2 disk cache.
    def disk_used_bytes : Int64
      @mutex.synchronize { @disk_used_bytes }
    end

    # Current number of entries in the `#head_size` LRU cache.
    def head_cache_size : Int32
      @mutex.synchronize { @head_cache.size }
    end

    # Returns the byte length of *path*, serving from the head LRU cache when
    # cached and fresh.
    def head_size(path : String) : Int64
      if never_cache_path?(path)
        @cache_misses.add(1_i64)
        return @inner.head_size(path)
      end

      if cached = lookup_head(path)
        @cache_hits.add(1_i64)
        return cached
      end

      @cache_misses.add(1_i64)
      epoch = current_mutation_epoch(path)
      size = @inner.head_size(path)
      store_head(path, size, expected_epoch: epoch)
      size
    end

    # Returns `ObjectMeta` for *path*, serving from the metadata LRU cache when
    # cached and fresh.
    def head(path : String) : ObjectMeta
      if never_cache_path?(path)
        @cache_misses.add(1_i64)
        return @inner.head(path)
      end

      if cached = lookup_meta(path)
        @cache_hits.add(1_i64)
        return cached
      end

      @cache_misses.add(1_i64)
      epoch = current_mutation_epoch(path)
      meta = @inner.head(path)
      store_meta(path, meta, expected_epoch: epoch)
      store_head(path, meta.size, expected_epoch: epoch)
      meta
    end

    # Reads the full object at *path*, checking RAM cache, then disk cache (for
    # immutable paths), and finally `#inner`, caching whole objects up to
    # `#max_object_cache_bytes`.
    def get(path : String) : Bytes
      if never_cache_path?(path)
        @cache_misses.add(1_i64)
        return @inner.get(path)
      end

      if cached = lookup_mem(path, WHOLE_OBJECT_BLOCK_IDX)
        @cache_hits.add(1_i64)
        return maybe_copy_read(cached)
      end

      immutable = !mutable_path?(path)
      epoch = current_mutation_epoch(path)
      if immutable && disk_enabled?
        if disk_data = read_disk_for_key(path, WHOLE_OBJECT_BLOCK_IDX, store_in_ram_up_to: @max_object_cache_bytes, expected_epoch: epoch)
          @disk_hits.add(1_i64)
          @cache_hits.add(1_i64)
          store_head(path, disk_data.size.to_i64, expected_epoch: epoch)
          return maybe_copy_read(disk_data)
        end
      end

      @cache_misses.add(1_i64)
      data = @inner.get(path)
      cache_whole_object(path, data, immutable, expected_epoch: epoch)
      data
    end

    # Reads the full object at *path* or returns `nil` if absent, using the RAM
    # and disk caches for hits and caching fetched objects up to
    # `#max_object_cache_bytes`.
    def get_if_exists(path : String) : Bytes?
      if never_cache_path?(path)
        @cache_misses.add(1_i64)
        return @inner.get_if_exists(path)
      end

      if cached = lookup_mem(path, WHOLE_OBJECT_BLOCK_IDX)
        @cache_hits.add(1_i64)
        return maybe_copy_read(cached)
      end

      immutable = !mutable_path?(path)
      epoch = current_mutation_epoch(path)
      if immutable && disk_enabled?
        if disk_data = read_disk_for_key(path, WHOLE_OBJECT_BLOCK_IDX, store_in_ram_up_to: @max_object_cache_bytes, expected_epoch: epoch)
          @disk_hits.add(1_i64)
          @cache_hits.add(1_i64)
          store_head(path, disk_data.size.to_i64, expected_epoch: epoch)
          return maybe_copy_read(disk_data)
        end
      end

      @cache_misses.add(1_i64)
      data = @inner.get_if_exists(path)
      return nil unless data
      cache_whole_object(path, data, immutable, expected_epoch: epoch)
      data
    end

    # Delegates conditional reads with `if_match` or `if_none_match` directly to
    # `#inner`; falls back to cached `#get` when neither precondition is set.
    def get_opts(path : String, options : GetOptions) : Bytes
      if options.if_match.nil? && options.if_none_match.nil?
        return get(path)
      end
      @inner.get_opts(path, options)
    end

    # Reads up to *length* bytes starting at *offset* from *path* via aligned
    # `#block_size` blocks, serving hits from RAM or the tier-2 disk cache and
    # deduplicating concurrent misses for the same block via single-flight.
    def get_range(path : String, offset : Int64, length : Int64) : Bytes
      if length <= 0_i64
        head_size(path)
        return Bytes.empty
      end

      custom_never_cache = !@never_cache_matcher.nil?
      if custom_never_cache && never_cache_path?(path)
        @cache_misses.add(1_i64)
        return @inner.get_range(path, offset, length)
      end

      start = offset < 0_i64 ? 0_i64 : offset
      bsize = @block_size.to_i64
      first_block = start // bsize
      end_pos = (length - 1_i64 > Int64::MAX - start) ? Int64::MAX : (start + length - 1_i64)
      last_block = end_pos // bsize

      # Single-lock fast path for RAM hits (whole object, single block, or 2-block straddle)
      # and direct mapped NVMe disk hits (single block).
      if @max_memory_bytes > 0_i64
        whole_data : Bytes? = nil
        b0_data : Bytes? = nil
        b1_data : Bytes? = nil
        disk_hit_node : DiskNode? = nil
        disk_hit_fd = -1
        disk_hit_dpath = ""
        disk_hit_size = 0_i64
        disk_hit_epoch = {0_u64, 0_u64}
        single_blk = first_block == last_block
        two_blks = last_block == first_block + 1_i64

        @mutex.synchronize do
          if pmap = mem_map_for_path_locked(path)
            if @whole_object_count > 0
              whole_data = lookup_mem_in_map_locked(pmap, WHOLE_OBJECT_BLOCK_IDX)
            end

            if whole_data.nil?
              if single_blk
                b0_data = lookup_mem_in_map_locked(pmap, first_block)
              elsif two_blks
                if d0 = lookup_mem_in_map_locked(pmap, first_block)
                  if d1 = lookup_mem_in_map_locked(pmap, last_block)
                    b0_data = d0
                    b1_data = d1
                  end
                end
              end
            end
          end

          if whole_data.nil? && single_blk && b0_data.nil? && disk_enabled? && @mutable_path_matcher.nil?
            if @in_flight_blocks.empty? || !@in_flight_blocks.has_key?(MemKey.new(path, first_block))
              if dmap = disk_map_for_path_locked(path)
                if dnode = dmap[first_block]?
                  disk_hit_node = dnode
                  disk_hit_dpath = dnode.disk_path
                  disk_hit_size = dnode.size
                  disk_hit_epoch = current_mutation_epoch(path)
                  if dnode.fd >= 0 && !dnode.fd_closing
                    dnode.fd_readers += 1
                    disk_hit_fd = dnode.fd
                    touch_fd_node_locked(dnode)
                  end
                end
              end
            end
          end
        end

        if whole = whole_data
          @cache_hits.add(1_i64)
          return Bytes.empty if start >= whole.size.to_i64
          avail = whole.size.to_i64 - start
          actual_len = Math.min(length, avail).to_i32
          return maybe_copy_read(whole[start.to_i32, actual_len])
        end

        if single_blk
          if block_data = b0_data
            @cache_hits.add(1_i64)
            return slice_from_block(block_data, start, first_block, bsize, length)
          end

          if dnode = disk_hit_node
            if disk_data = complete_mapped_disk_read(path, first_block, dnode, disk_hit_fd, disk_hit_dpath, disk_hit_size, disk_hit_epoch)
              @disk_hits.add(1_i64)
              @cache_hits.add(1_i64)
              return slice_from_block(disk_data, start, first_block, bsize, length)
            end
          end
        elsif two_blks && (d0 = b0_data) && (d1 = b1_data)
          @cache_hits.add(2_i64)
          return slice_from_two_blocks(d0, d1, start, first_block, bsize, length)
        end
      end

      if !custom_never_cache && never_cache_path?(path)
        @cache_misses.add(1_i64)
        return @inner.get_range(path, offset, length)
      end

      immutable = !mutable_path?(path)

      # Single-block path avoids intermediate IO::Memory allocation.
      if first_block == last_block
        block_data = fetch_block(path, first_block, immutable)
        return slice_from_block(block_data, start, first_block, bsize, length)
      end

      max_initial_cap = Math.max(@block_size.to_i64 * 4_i64, 256_i64 * 1024)
      initial_cap = Math.min(length, max_initial_cap).to_i32
      buf_io = IO::Memory.new(initial_cap)
      remaining = length
      cur_pos = start
      block_idx = first_block

      while block_idx <= last_block && remaining > 0_i64
        block_data = fetch_block(path, block_idx, immutable)
        block_start = block_idx * bsize
        in_block_off = (cur_pos - block_start).to_i32
        break if in_block_off >= block_data.size

        available = block_data.size - in_block_off
        take = Math.min(remaining, available.to_i64).to_i32
        buf_io.write(block_data[in_block_off, take])
        cur_pos += take.to_i64
        remaining -= take.to_i64

        # Short block indicates EOF; do not request subsequent blocks.
        break if block_data.size < @block_size
        block_idx += 1_i64
      end

      buf_io.to_slice
    end

    # Returns a seekable `RangeReadIO` whose chunk size matches `#block_size`.
    def open_read_io(path : String) : IO
      RangeReadIO.new(self, path, chunk_size: @block_size)
    end

    # Streams writes through to `#inner` and invalidates all cached entries for
    # *path* on completion (or error).
    def open_write(path : String, &) : Nil
      nested : Array(CachingObjectStore)? = nil
      target : ObjectStore = @inner
      while target.is_a?(CachingObjectStore)
        (nested ||= [] of CachingObjectStore) << target
        target = target.inner
      end
      begin
        {% begin %}
          case target
          {% for t in ObjectStore.includers %}
            {% unless t.module? || t.visibility == :private || t <= CachingObjectStore %}
            when {{t}}
              target.open_write(path) { |io| yield io }
            {% end %}
          {% end %}
          else
            upload = target.put_multipart(path)
            io = MultipartWriteIO.new(upload)
            begin
              yield io
              io.flush
              upload.complete
            rescue ex
              upload.abort unless upload.closed?
              raise ex
            ensure
              io.close
            end
          end
        {% end %}
      ensure
        nested.try(&.each(&.invalidate(path)))
        invalidate(path)
      end
    end

    # Starts a multipart upload on `#inner` wrapped so `#invalidate` is called
    # for *path* when the upload completes.
    def put_multipart(path : String) : MultipartUpload
      CachingMultipartUpload.new(@inner.put_multipart(path), self, path)
    end

    # Writes *data* to `#inner` and invalidates all cached entries for *path*.
    def put(path : String, data : Bytes) : Nil
      @inner.put(path, data)
      invalidate(path)
    end

    # Delegates `#put_if_absent` to `#inner` and invalidates *path* if created.
    def put_if_absent(path : String, data : Bytes) : Bool
      created = @inner.put_if_absent(path, data)
      invalidate(path) if created
      created
    end

    # Delegates `#put_opts` to `#inner` and invalidates *path* upon success.
    def put_opts(path : String, data : Bytes, mode : PutMode = PutMode::Overwrite) : ObjectMeta
      meta = @inner.put_opts(path, data, mode)
      invalidate(path)
      meta
    end

    # Delegates `#copy` to `#inner` and invalidates destination *to*.
    def copy(from : String, to : String) : Nil
      @inner.copy(from, to)
      invalidate(to)
    end

    # Delegates `#copy_if_not_exists` to `#inner` and invalidates destination *to*.
    def copy_if_not_exists(from : String, to : String) : Nil
      @inner.copy_if_not_exists(from, to)
      invalidate(to)
    end

    # Delegates `#rename` to `#inner` and invalidates both *from* and *to*.
    def rename(from : String, to : String) : Nil
      @inner.rename(from, to)
      invalidate(from)
      invalidate(to) unless from == to
    end

    # Delegates `#delete` to `#inner` and invalidates *path*.
    def delete(path : String) : Nil
      @inner.delete(path)
      invalidate(path)
    end

    # Delegates `#delete_many` to `#inner` and invalidates every path in *paths*.
    def delete_many(paths : Array(String)) : Int32
      deleted = @inner.delete_many(paths)
      paths.each { |p| invalidate(p) }
      deleted
    end

    # Delegates `#list` directly to `#inner` (listings are never cached).
    def list(prefix : String = "") : Array(String)
      @inner.list(prefix)
    end

    # Delegates `#list_with_delimiter` directly to `#inner`.
    def list_with_delimiter(prefix : String = "") : ListResult
      @inner.list_with_delimiter(prefix)
    end

    # Delegates `#exists?` directly to `#inner`.
    def exists?(path : String) : Bool
      @inner.exists?(path)
    end

    # Removes all cached head, metadata, RAM, and disk entries for *path* in
    # O(cached blocks for path) time and bumps the path's mutation epoch to
    # fence out concurrent stale cache fills.
    def invalidate(path : String) : Nil
      to_unlink = [] of String
      fds_to_close = [] of Int32
      need_phash = disk_enabled? && @mutex.synchronize { @unmapped_disk_entries > 0 }
      phash = need_phash ? path_hash_for(path) : nil

      @mutex.synchronize do
        @mutation_epochs[epoch_stripe_index(path)].bump
        @head_cache.delete(path)
        @meta_cache.delete(path)
        @in_flight_blocks.reject! { |k, _| k.path == path } unless @in_flight_blocks.empty?

        if pmap = @mem_by_path.delete(path)
          if @last_mem_path == path
            @last_mem_path = nil
            @last_mem_map = nil
          end
          pmap.each_value do |removed|
            unlink_mem_node_locked(removed)
            @memory_used_bytes -= removed.data.size.to_i64
            @whole_object_count -= 1 if removed.block_idx == WHOLE_OBJECT_BLOCK_IDX
          end
        end

        if dmap = @disk_by_path.delete(path)
          if @last_disk_path == path
            @last_disk_path = nil
            @last_disk_map = nil
          end
          dmap.each_value do |node|
            @disk_entries.delete(node.disk_key)
            remove_disk_node_locked(node, to_unlink, fds_to_close, remove_from_path_map: false)
          end
        end

        # Also remove ALL warm-start whole-object and block disk entries for `path`
        # that have not yet been mapped into @disk_by_path.
        if ph = phash
          if hmap = @unmapped_by_path_hash.delete(ph)
            hmap.each_value do |node|
              if @disk_entries.delete(node.disk_key)
                remove_disk_node_locked(node, to_unlink, fds_to_close, remove_from_path_map: false, remove_from_unmapped: false)
              end
            end
          end
        end
      end

      fds_to_close.each { |fd| close_fd(fd) }
      to_unlink.each { |p| File.delete?(p) }
    end

    # Clears all cached entries from RAM and local disk, closing cached file
    # descriptors and unlinking cached disk files.
    def clear : Nil
      to_unlink = [] of String
      fds_to_close = [] of Int32
      @mutex.synchronize do
        @clear_epoch.add(1_u64)
        @head_cache.clear
        @meta_cache.clear
        @mem_by_path.clear
        @last_mem_path = nil
        @last_mem_map = nil
        @mem_head = nil
        @mem_tail = nil
        @whole_object_count = 0
        @in_flight_blocks.clear
        @memory_used_bytes = 0_i64

        @disk_entries.each_value do |node|
          stage_unlink_locked(node.disk_path, to_unlink)
          close_disk_node_fd_locked(node, fds_to_close)
        end
        @disk_entries.clear
        @disk_by_path.clear
        @unmapped_by_path_hash.clear
        @last_disk_path = nil
        @last_disk_map = nil
        @disk_head = nil
        @disk_tail = nil
        @unmapped_disk_entries = 0
        @disk_used_bytes = 0_i64
      end
      fds_to_close.each { |fd| close_fd(fd) }
      to_unlink.each { |p| File.delete?(p) }
    end

    # Returns `true` if *path* is treated as mutable metadata subject to
    # `#metadata_ttl` (and excluded from permanent disk caching).
    #
    # Uses the custom `mutable_path_matcher` proc if provided; otherwise matches
    # `latest.json`, `*/latest.json`, `watermark`, `watermark.*`, `*/watermark*`,
    # `_locks/*`, `_leases/*`, `*.lock`, `*.lease`, and `*.tombstone*`.
    def mutable_path?(path : String) : Bool
      if matcher = @mutable_path_matcher
        return matcher.call(path)
      end
      path == "latest.json" ||
        path.ends_with?("/latest.json") ||
        path == "watermark" ||
        path.starts_with?("watermark.") ||
        path.includes?("/watermark") ||
        path.starts_with?("_locks/") ||
        path.includes?("/_locks/") ||
        path.starts_with?("_leases/") ||
        path.includes?("/_leases/") ||
        path.ends_with?(".lock") ||
        path.ends_with?(".lease") ||
        path.includes?(".tombstone")
    end

    # Returns `true` if *path* bypasses all cache tiers completely.
    #
    # Matches the custom `never_cache_matcher` proc if provided (otherwise
    # `_leases/*`, `_locks/*`, `*.lease`, `*.lock`, and `*.tombstone*`), and
    # also returns `true` for any `#mutable_path?` when `#metadata_ttl <= 0`.
    def never_cache_path?(path : String) : Bool
      if matcher = @never_cache_matcher
        return true if matcher.call(path)
      else
        return true if default_never_cache_path?(path)
      end
      @metadata_ttl <= Time::Span::ZERO && mutable_path?(path)
    end

    private def default_never_cache_path?(path : String) : Bool
      path.starts_with?("_leases/") ||
        path.includes?("/_leases/") ||
        path.ends_with?(".lease") ||
        path.starts_with?("_locks/") ||
        path.includes?("/_locks/") ||
        path.ends_with?(".lock") ||
        path.includes?(".tombstone")
    end

    @[AlwaysInline]
    private def epoch_stripe_index(path : String) : Int32
      (path.hash & (MUTATION_EPOCH_STRIPES - 1).to_u64).to_i32
    end

    @[AlwaysInline]
    private def current_mutation_epoch(path : String) : EpochSnapshot
      {@mutation_epochs[epoch_stripe_index(path)].get, @clear_epoch.get(:acquire)}
    end

    @[AlwaysInline]
    private def epoch_matches?(path : String, expected : EpochSnapshot) : Bool
      @mutation_epochs[epoch_stripe_index(path)].get == expected[0] &&
        @clear_epoch.get(:acquire) == expected[1]
    end

    private def disk_enabled? : Bool
      !@disk_cache_dir.nil? && @max_disk_bytes > 0_i64
    end

    private def expires_at_for(immutable : Bool) : {Bool, Time::Instant?}
      return {true, nil} if immutable
      return {false, nil} if @metadata_ttl <= Time::Span::ZERO
      {true, Time.instant + @metadata_ttl}
    end

    @[AlwaysInline]
    private def alloc_bytes_uninit(size : Int32) : Bytes
      return Bytes.empty if size <= 0
      ptr = GC.malloc_atomic(size.to_u64).as(Pointer(UInt8))
      Bytes.new(ptr, size)
    end

    @[AlwaysInline]
    private def maybe_copy_read(slice : Bytes) : Bytes
      @copy_on_read ? copy_bytes(slice) : slice
    end

    @[AlwaysInline]
    private def slice_from_block(block_data : Bytes, start : Int64, block_idx : Int64, bsize : Int64, length : Int64) : Bytes
      in_block_off = (start - block_idx * bsize).to_i32
      return Bytes.empty if in_block_off >= block_data.size
      avail = (block_data.size - in_block_off).to_i64
      actual_len = Math.min(length, avail).to_i32
      maybe_copy_read(block_data[in_block_off, actual_len])
    end

    @[AlwaysInline]
    private def slice_from_two_blocks(d0 : Bytes, d1 : Bytes, start : Int64, first_block : Int64, bsize : Int64, length : Int64) : Bytes
      in_off0 = (start - first_block * bsize).to_i32
      return Bytes.empty if in_off0 >= d0.size
      avail0 = d0.size - in_off0
      take0 = Math.min(length, avail0.to_i64).to_i32
      rem = length - take0.to_i64
      if rem <= 0_i64 || d0.size < @block_size || d1.empty?
        return maybe_copy_read(d0[in_off0, take0])
      end
      take1 = Math.min(rem, d1.size.to_i64).to_i32
      dst = alloc_bytes_uninit(take0 + take1)
      Intrinsics.memcpy(dst.to_unsafe.as(Void*), (d0.to_unsafe + in_off0).as(Void*), take0.to_u64, false)
      Intrinsics.memcpy((dst.to_unsafe + take0).as(Void*), d1.to_unsafe.as(Void*), take1.to_u64, false)
      dst
    end

    private def fetch_block(path : String, block_idx : Int64, immutable : Bool) : Bytes
      key = MemKey.new(path, block_idx)
      leader = false
      flight : InFlightBlock? = nil
      epoch = {0_u64, 0_u64}

      disk_hit_node : DiskNode? = nil
      disk_hit_fd = -1
      disk_hit_dpath = ""
      disk_hit_size = 0_i64

      cached_hit : Bytes? = @mutex.synchronize do
        if @max_memory_bytes > 0_i64
          if data = lookup_mem_locked(path, block_idx)
            break data
          end
        end

        if existing = @in_flight_blocks[key]?
          flight = existing
          break nil
        end

        if immutable && disk_enabled?
          if dmap = disk_map_for_path_locked(path)
            if dnode = dmap[block_idx]?
              disk_hit_node = dnode
              disk_hit_dpath = dnode.disk_path
              disk_hit_size = dnode.size
              epoch = current_mutation_epoch(path)
              if dnode.fd >= 0 && !dnode.fd_closing
                dnode.fd_readers += 1
                disk_hit_fd = dnode.fd
                touch_fd_node_locked(dnode)
              end
              break nil
            end
          end
        end

        f = InFlightBlock.new
        @in_flight_blocks[key] = f
        flight = f
        leader = true
        epoch = current_mutation_epoch(path)
        nil
      end

      if cached = cached_hit
        @cache_hits.add(1_i64)
        return cached
      end

      if dnode = disk_hit_node
        if disk_data = complete_mapped_disk_read(path, block_idx, dnode, disk_hit_fd, disk_hit_dpath, disk_hit_size, epoch)
          @disk_hits.add(1_i64)
          @cache_hits.add(1_i64)
          return disk_data
        end
        return fetch_block_after_disk_miss(key, path, block_idx, immutable)
      end

      unless leader
        data = flight.not_nil!.wait
        @cache_hits.add(1_i64)
        return data
      end

      complete_leader_fetch(key, path, block_idx, immutable, flight.not_nil!, epoch)
    end

    private def fetch_block_after_disk_miss(key : MemKey, path : String, block_idx : Int64, immutable : Bool) : Bytes
      leader = false
      flight : InFlightBlock? = nil
      epoch = {0_u64, 0_u64}

      cached_hit : Bytes? = @mutex.synchronize do
        if @max_memory_bytes > 0_i64
          if data = lookup_mem_locked(path, block_idx)
            break data
          end
        end

        if existing = @in_flight_blocks[key]?
          flight = existing
        else
          f = InFlightBlock.new
          @in_flight_blocks[key] = f
          flight = f
          leader = true
          epoch = current_mutation_epoch(path)
        end
        nil
      end

      if cached = cached_hit
        @cache_hits.add(1_i64)
        return cached
      end

      unless leader
        data = flight.not_nil!.wait
        @cache_hits.add(1_i64)
        return data
      end

      complete_leader_fetch(key, path, block_idx, immutable, flight.not_nil!, epoch)
    end

    private def complete_leader_fetch(
      key : MemKey,
      path : String,
      block_idx : Int64,
      immutable : Bool,
      f : InFlightBlock,
      epoch : EpochSnapshot,
    ) : Bytes
      begin
        if immutable && disk_enabled?
          if disk_data = read_disk_for_key(path, block_idx, store_in_ram_up_to: @max_memory_bytes, expected_epoch: epoch)
            @disk_hits.add(1_i64)
            @cache_hits.add(1_i64)
            @mutex.synchronize { @in_flight_blocks.delete(key) if @in_flight_blocks[key]?.same?(f) }
            f.finish(disk_data)
            return disk_data
          end
        end

        @cache_misses.add(1_i64)
        block_start = block_idx * @block_size.to_i64
        data = @inner.get_range(path, block_start, @block_size.to_i64)
        unless data.empty?
          should_cache, expires_at = expires_at_for(immutable)
          if should_cache
            store_mem(path, block_idx, copy_bytes(data), expires_at, expected_epoch: epoch)
          end
          if immutable && disk_enabled?
            phash = path_hash_for(path)
            write_disk(block_disk_key(phash, block_idx), phash, path, block_idx, data, expected_epoch: epoch)
          end
        end

        @mutex.synchronize { @in_flight_blocks.delete(key) if @in_flight_blocks[key]?.same?(f) }
        f.finish(data)
        data
      rescue ex
        @mutex.synchronize { @in_flight_blocks.delete(key) if @in_flight_blocks[key]?.same?(f) }
        f.fail(ex)
        raise ex
      end
    end

    private def cache_whole_object(path : String, data : Bytes, immutable : Bool, expected_epoch : EpochSnapshot? = nil) : Nil
      store_head(path, data.size.to_i64, expected_epoch: expected_epoch)
      return if data.size.to_i64 > @max_object_cache_bytes

      should_cache, expires_at = expires_at_for(immutable)
      if should_cache
        store_mem(path, WHOLE_OBJECT_BLOCK_IDX, copy_bytes(data), expires_at, expected_epoch: expected_epoch)
      end
      if immutable && disk_enabled?
        phash = path_hash_for(path)
        write_disk(object_disk_key(phash), phash, path, WHOLE_OBJECT_BLOCK_IDX, data, expected_epoch: expected_epoch)
      end
    end

    private def lookup_head(path : String) : Int64?
      return nil if @max_head_entries <= 0
      @mutex.synchronize do
        entry = @head_cache.delete(path)
        return nil unless entry
        if exp = entry.expires_at
          return nil if Time.instant >= exp
        end
        @head_cache[path] = entry
        entry.size
      end
    end

    private def store_head(path : String, size : Int64, expected_epoch : EpochSnapshot? = nil) : Nil
      return if @max_head_entries <= 0
      should_cache, expires_at = expires_at_for(!mutable_path?(path))
      return unless should_cache

      @mutex.synchronize do
        return if expected_epoch && !epoch_matches?(path, expected_epoch)
        @head_cache.delete(path)
        while @head_cache.size >= @max_head_entries
          @head_cache.shift
          @evictions.add(1_i64)
        end
        @head_cache[path] = HeadEntry.new(size, expires_at)
      end
    end

    private def lookup_meta(path : String) : ObjectMeta?
      return nil if @max_head_entries <= 0
      @mutex.synchronize do
        entry = @meta_cache.delete(path)
        return nil unless entry
        if exp = entry.expires_at
          return nil if Time.instant >= exp
        end
        @meta_cache[path] = entry
        entry.meta
      end
    end

    private def store_meta(path : String, meta : ObjectMeta, expected_epoch : EpochSnapshot? = nil) : Nil
      return if @max_head_entries <= 0
      should_cache, expires_at = expires_at_for(!mutable_path?(path))
      return unless should_cache

      @mutex.synchronize do
        return if expected_epoch && !epoch_matches?(path, expected_epoch)
        @meta_cache.delete(path)
        while @meta_cache.size >= @max_head_entries
          @meta_cache.shift
          @evictions.add(1_i64)
        end
        @meta_cache[path] = MetaEntry.new(meta, expires_at)
      end
    end

    @[AlwaysInline]
    private def mem_map_for_path_locked(path : String) : Hash(Int64, MemNode)?
      if (lp = @last_mem_path) && (path.same?(lp) || path == lp)
        return @last_mem_map
      end
      if m = @mem_by_path[path]?
        @last_mem_path = path
        @last_mem_map = m
        return m
      end
      nil
    end

    @[AlwaysInline]
    private def disk_map_for_path_locked(path : String) : Hash(Int64, DiskNode)?
      if (lp = @last_disk_path) && (path.same?(lp) || path == lp)
        return @last_disk_map
      end
      if m = @disk_by_path[path]?
        @last_disk_path = path
        @last_disk_map = m
        return m
      end
      nil
    end

    private def lookup_mem(path : String, block_idx : Int64) : Bytes?
      return nil if @max_memory_bytes <= 0_i64
      @mutex.synchronize { lookup_mem_locked(path, block_idx) }
    end

    @[AlwaysInline]
    private def lookup_mem_locked(path : String, block_idx : Int64) : Bytes?
      pmap = mem_map_for_path_locked(path)
      return nil unless pmap
      lookup_mem_in_map_locked(pmap, block_idx)
    end

    @[AlwaysInline]
    private def lookup_mem_in_map_locked(pmap : Hash(Int64, MemNode), block_idx : Int64) : Bytes?
      node = pmap[block_idx]?
      return nil unless node
      if exp = node.expires_at
        if Time.instant >= exp
          pmap.delete(block_idx)
          if pmap.empty?
            @mem_by_path.delete(node.path)
            if @last_mem_path == node.path
              @last_mem_path = nil
              @last_mem_map = nil
            end
          end
          unlink_mem_node_locked(node)
          @memory_used_bytes -= node.data.size.to_i64
          @whole_object_count -= 1 if block_idx == WHOLE_OBJECT_BLOCK_IDX
          return nil
        end
      end
      touch_mem_node_locked(node)
      node.data
    end

    @[AlwaysInline]
    private def touch_mem_node_locked(node : MemNode) : Nil
      return if node.same?(@mem_tail)
      unlink_mem_node_locked(node)
      append_mem_node_locked(node)
    end

    @[AlwaysInline]
    private def append_mem_node_locked(node : MemNode) : Nil
      node.prev = @mem_tail
      node.next = nil
      if tail = @mem_tail
        tail.next = node
      else
        @mem_head = node
      end
      @mem_tail = node
    end

    @[AlwaysInline]
    private def unlink_mem_node_locked(node : MemNode) : Nil
      prev_n = node.prev
      next_n = node.next
      if prev_n
        prev_n.next = next_n
      else
        @mem_head = next_n
      end
      if next_n
        next_n.prev = prev_n
      else
        @mem_tail = prev_n
      end
      node.prev = nil
      node.next = nil
    end

    private def store_mem(path : String, block_idx : Int64, data : Bytes, expires_at : Time::Instant?, expected_epoch : EpochSnapshot? = nil) : Nil
      size = data.size.to_i64
      return if @max_memory_bytes <= 0_i64 || size > @max_memory_bytes

      @mutex.synchronize do
        store_mem_locked(path, block_idx, data, expires_at, expected_epoch)
      end
    end

    private def store_mem_locked(path : String, block_idx : Int64, data : Bytes, expires_at : Time::Instant?, expected_epoch : EpochSnapshot? = nil) : Nil
      size = data.size.to_i64
      return if @max_memory_bytes <= 0_i64 || size > @max_memory_bytes
      return if expected_epoch && !epoch_matches?(path, expected_epoch)

      pmap = mem_map_for_path_locked(path)
      if pmap
        if existing = pmap[block_idx]?
          @memory_used_bytes -= existing.data.size.to_i64
          existing.data = data
          existing.expires_at = expires_at
          touch_mem_node_locked(existing)
          while @memory_used_bytes + size > @max_memory_bytes && (head = @mem_head) && !head.same?(existing)
            evict_mem_node_locked(head, preserve_path: path)
          end
          @memory_used_bytes += size
          return
        end
      end

      while @memory_used_bytes + size > @max_memory_bytes && (head = @mem_head)
        evict_mem_node_locked(head, preserve_path: path)
      end

      unless pmap
        pmap = Hash(Int64, MemNode).new
        @mem_by_path[path] = pmap
        @last_mem_path = path
        @last_mem_map = pmap
      end

      node = MemNode.new(path, block_idx, data, expires_at)
      pmap[block_idx] = node
      append_mem_node_locked(node)
      @memory_used_bytes += size
      @whole_object_count += 1 if block_idx == WHOLE_OBJECT_BLOCK_IDX
    end

    private def evict_mem_node_locked(node : MemNode, preserve_path : String? = nil) : Nil
      epath = node.path
      if pmap = mem_map_for_path_locked(epath)
        pmap.delete(node.block_idx)
        if pmap.empty? && epath != preserve_path
          @mem_by_path.delete(epath)
          if @last_mem_path == epath
            @last_mem_path = nil
            @last_mem_map = nil
          end
        end
      end
      unlink_mem_node_locked(node)
      @memory_used_bytes -= node.data.size.to_i64
      @whole_object_count -= 1 if node.block_idx == WHOLE_OBJECT_BLOCK_IDX
      @evictions.add(1_i64)
    end

    # --- Disk LRU & FD LRU helpers (must be called under `@mutex`) ---

    @[AlwaysInline]
    private def touch_disk_node_locked(node : DiskNode) : Nil
      return if node.same?(@disk_tail)
      unlink_disk_node_locked(node)
      append_disk_node_locked(node)
    end

    @[AlwaysInline]
    private def append_disk_node_locked(node : DiskNode) : Nil
      node.prev = @disk_tail
      node.next = nil
      if tail = @disk_tail
        tail.next = node
      else
        @disk_head = node
      end
      @disk_tail = node
    end

    @[AlwaysInline]
    private def unlink_disk_node_locked(node : DiskNode) : Nil
      prev_n = node.prev
      next_n = node.next
      if prev_n
        prev_n.next = next_n
      else
        @disk_head = next_n
      end
      if next_n
        next_n.prev = prev_n
      else
        @disk_tail = prev_n
      end
      node.prev = nil
      node.next = nil
    end

    @[AlwaysInline]
    private def touch_fd_node_locked(node : DiskNode) : Nil
      return if node.same?(@fd_tail)
      unlink_fd_node_locked(node)
      append_fd_node_locked(node)
    end

    @[AlwaysInline]
    private def append_fd_node_locked(node : DiskNode) : Nil
      node.fd_prev = @fd_tail
      node.fd_next = nil
      if tail = @fd_tail
        tail.fd_next = node
      else
        @fd_head = node
      end
      @fd_tail = node
    end

    @[AlwaysInline]
    private def unlink_fd_node_locked(node : DiskNode) : Nil
      prev_n = node.fd_prev
      next_n = node.fd_next
      if prev_n
        prev_n.fd_next = next_n
      else
        @fd_head = next_n
      end
      if next_n
        next_n.fd_prev = prev_n
      else
        @fd_tail = prev_n
      end
      node.fd_prev = nil
      node.fd_next = nil
    end

    private def attach_fd_locked(node : DiskNode, fd : Int32, fds_to_close : Array(Int32)) : Bool
      if @max_open_disk_fds <= 0 || node.fd >= 0 || node.fd_closing
        return false
      end

      while @open_fd_count >= @max_open_disk_fds
        victim = @fd_head
        while victim && victim.fd_readers > 0
          victim = victim.fd_next
        end
        break unless victim
        vfd = victim.fd
        victim.fd = -1
        unlink_fd_node_locked(victim)
        @open_fd_count -= 1
        fds_to_close << vfd if vfd >= 0
      end

      if @open_fd_count >= @max_open_disk_fds
        return false
      end

      node.fd = fd
      append_fd_node_locked(node)
      @open_fd_count += 1
      true
    end

    private def close_disk_node_fd_locked(node : DiskNode, fds_to_close : Array(Int32)) : Nil
      return if node.fd_closing
      node.fd_closing = true
      if node.fd >= 0
        unlink_fd_node_locked(node)
        @open_fd_count -= 1
        if node.fd_readers == 0
          fds_to_close << node.fd
          node.fd = -1
          node.fd_closing = false
        end
      else
        node.fd_closing = false
      end
    end

    private def stage_unlink_locked(disk_path : String, to_unlink : Array(String)) : Nil
      @unlink_seq &+= 1_u64
      del_path = "#{disk_path}.del.#{Process.pid}.#{@unlink_seq}"
      begin
        File.rename(disk_path, del_path)
        to_unlink << del_path
      rescue File::NotFoundError
        # Already deleted or never existed
      rescue
        to_unlink << disk_path
      end
    end

    private def remove_disk_node_locked(
      node : DiskNode,
      to_unlink : Array(String),
      fds_to_close : Array(Int32),
      remove_from_path_map : Bool = true,
      remove_from_unmapped : Bool = true,
      unlink_file : Bool = true,
    ) : Nil
      unlink_disk_node_locked(node)
      @disk_used_bytes -= node.size
      stage_unlink_locked(node.disk_path, to_unlink) if unlink_file
      close_disk_node_fd_locked(node, fds_to_close)
      if (p = node.path) && (bidx = node.block_idx)
        if remove_from_path_map
          if dmap = @disk_by_path[p]?
            dmap.delete(bidx)
            if dmap.empty?
              @disk_by_path.delete(p)
              if @last_disk_path == p
                @last_disk_path = nil
                @last_disk_map = nil
              end
            end
          end
        end
      elsif node.path.nil?
        @unmapped_disk_entries -= 1 if @unmapped_disk_entries > 0
        if remove_from_unmapped
          if hmap = @unmapped_by_path_hash[node.path_hash]?
            hmap.delete(node.disk_key)
            @unmapped_by_path_hash.delete(node.path_hash) if hmap.empty?
          end
        end
      end
    end

    private def path_hash_for(path : String) : String
      Digest::SHA256.hexdigest(path)
    end

    private def object_disk_key(path_hash : String) : String
      "#{path_hash}/obj.bin"
    end

    private def block_disk_key(path_hash : String, block_idx : Int64) : String
      "#{path_hash}/blk_#{@block_size}_#{block_idx}.bin"
    end

    private def disk_path_for(disk_key : String) : String
      dir = @disk_cache_dir.not_nil!
      File.join(dir, disk_key[0, 2], disk_key)
    end

    private def init_disk_cache(dir : String) : Nil
      Dir.mkdir_p(dir)
      discovered = [] of {Time, String, String, String, Int64}

      Dir.each_child(dir) do |shard|
        shard_dir = File.join(dir, shard)
        if File.directory?(shard_dir)
          Dir.each_child(shard_dir) do |entry|
            entry_path = File.join(shard_dir, entry)
            if File.directory?(entry_path)
              Dir.each_child(entry_path) do |fname|
                full = File.join(entry_path, fname)
                if fname.includes?(".tmp.") || fname.includes?(".del.")
                  File.delete?(full)
                elsif fname.ends_with?(".bin")
                  if info = File.info?(full)
                    dkey = "#{entry}/#{fname}"
                    discovered << {info.modification_time, dkey, entry, full, info.size.to_i64}
                  end
                end
              end
            elsif entry.includes?(".tmp.") || entry.includes?(".del.")
              File.delete?(entry_path)
            end
          end
        elsif shard.includes?(".tmp.") || shard.includes?(".del.")
          File.delete?(shard_dir)
        end
      end

      # Oldest modified first (LRU head) -> newest last (MRU tail).
      discovered.sort_by!(&.[0])
      to_unlink = [] of String
      fds_to_close = [] of Int32

      @mutex.synchronize do
        discovered.each do |_, dkey, phash, full, sz|
          node = DiskNode.new(dkey, phash, nil, nil, full, sz)
          @disk_entries[dkey] = node
          hmap = @unmapped_by_path_hash[phash] ||= Hash(String, DiskNode).new
          hmap[dkey] = node
          append_disk_node_locked(node)
          @disk_used_bytes += sz
          @unmapped_disk_entries += 1
        end

        while @disk_used_bytes > @max_disk_bytes && (head = @disk_head)
          @disk_entries.delete(head.disk_key)
          remove_disk_node_locked(head, to_unlink, fds_to_close, remove_from_path_map: true)
          @evictions.add(1_i64)
        end
      end

      fds_to_close.each { |fd| close_fd(fd) }
      to_unlink.each { |p| File.delete?(p) }
    end

    private def close_fd(fd : Int32) : Nil
      {% if flag?(:unix) %}
        LibC.close(fd)
      {% end %}
    end

    private def pread_exact(fd : Int32, dst : Bytes) : Bool
      {% if flag?(:unix) %}
        total = 0
        target = dst.size
        ptr = dst.to_unsafe
        while total < target
          n = LibC.pread(fd, (ptr + total).as(Void*), (target - total).to_u64, total.to_i64)
          if n < 0
            next if Errno.value == Errno::EINTR
            return false
          end
          return false if n == 0
          total += n.to_i32
        end
        true
      {% else %}
        false
      {% end %}
    end

    # Completes a mapped NVMe disk hit (started under Lock #1): performs `pread`
    # outside the lock, then in a single Lock #2 updates disk LRU, attaches/releases
    # the cached FD, and promotes the block into RAM.
    private def complete_mapped_disk_read(
      path : String,
      block_idx : Int64,
      node : DiskNode,
      pinned_fd : Int32,
      dpath : String,
      expected_size : Int64,
      epoch : EpochSnapshot,
      store_in_ram_up_to : Int64 = @max_memory_bytes,
    ) : Bytes?
      buf = alloc_bytes_uninit(expected_size.to_i32)
      opened_fd = -1
      ok = false

      {% if flag?(:unix) %}
        if pinned_fd >= 0
          ok = pread_exact(pinned_fd, buf)
        else
          opened_fd = LibC.open(dpath.to_unsafe, LibC::O_RDONLY | LibC::O_CLOEXEC)
          if opened_fd >= 0
            ok = pread_exact(opened_fd, buf)
          end
        end
      {% else %}
        begin
          File.open(dpath, "rb") { |f| f.read_fully(buf) }
          ok = true
        rescue
          ok = false
        end
      {% end %}

      fds_to_close = [] of Int32
      unless ok
        fds_to_close << opened_fd if opened_fd >= 0
        @mutex.synchronize do
          if pinned_fd >= 0
            node.fd_readers -= 1
            if node.fd_closing && node.fd_readers == 0 && node.fd >= 0
              fds_to_close << node.fd
              node.fd = -1
              node.fd_closing = false
            end
          end
          if @disk_entries[node.disk_key]?.same?(node)
            @disk_entries.delete(node.disk_key)
            dummy_unlink = [] of String
            remove_disk_node_locked(node, dummy_unlink, fds_to_close, remove_from_path_map: true, unlink_file: false)
          end
        end
        fds_to_close.each { |fd| close_fd(fd) }
        return nil
      end

      @mutex.synchronize do
        if pinned_fd >= 0
          node.fd_readers -= 1
          if node.fd_closing && node.fd_readers == 0 && node.fd >= 0
            fds_to_close << node.fd
            node.fd = -1
            node.fd_closing = false
          end
        elsif opened_fd >= 0
          if @disk_entries[node.disk_key]?.same?(node) && epoch_matches?(path, epoch)
            unless attach_fd_locked(node, opened_fd, fds_to_close)
              fds_to_close << opened_fd
            end
          else
            fds_to_close << opened_fd
          end
        end

        if @disk_entries[node.disk_key]?.same?(node)
          touch_disk_node_locked(node)
        end

        if expected_size <= store_in_ram_up_to
          store_mem_locked(path, block_idx, buf, nil, expected_epoch: epoch)
        end
      end

      fds_to_close.each { |fd| close_fd(fd) } unless fds_to_close.empty?
      buf
    end

    # Looks up a disk cache entry by `(path, block_idx)` first (zero SHA-256), falling back
    # to SHA-256 lookup only if unmapped warm-start entries exist on disk.
    private def read_disk_for_key(
      path : String,
      block_idx : Int64,
      store_in_ram_up_to : Int64,
      expected_epoch : EpochSnapshot,
    ) : Bytes?
      node : DiskNode? = nil
      pinned_fd = -1
      dpath = ""
      expected_size = 0_i64
      has_unmapped = false

      @mutex.synchronize do
        if dmap = disk_map_for_path_locked(path)
          if found = dmap[block_idx]?
            node = found
            dpath = found.disk_path
            expected_size = found.size
            if found.fd >= 0 && !found.fd_closing
              found.fd_readers += 1
              pinned_fd = found.fd
              touch_fd_node_locked(found)
            end
          end
        end
        has_unmapped = @unmapped_disk_entries > 0 if node.nil?
      end

      if found = node
        return complete_mapped_disk_read(path, block_idx, found, pinned_fd, dpath, expected_size, expected_epoch, store_in_ram_up_to: store_in_ram_up_to)
      end

      return nil unless has_unmapped

      # Warm-start path: compute deterministic SHA-256 key outside mutex and map it once.
      phash = path_hash_for(path)
      dkey = block_idx == WHOLE_OBJECT_BLOCK_IDX ? object_disk_key(phash) : block_disk_key(phash, block_idx)
      @mutex.synchronize do
        if found = @disk_entries[dkey]?
          if found.path.nil?
            found.path = path
            found.block_idx = block_idx
            dmap = @disk_by_path[path] ||= Hash(Int64, DiskNode).new
            dmap[block_idx] = found
            @last_disk_path = path
            @last_disk_map = dmap
            @unmapped_disk_entries -= 1 if @unmapped_disk_entries > 0
            if hmap = @unmapped_by_path_hash[found.path_hash]?
              hmap.delete(dkey)
              @unmapped_by_path_hash.delete(found.path_hash) if hmap.empty?
            end
          end
          node = found
          dpath = found.disk_path
          expected_size = found.size
          if found.fd >= 0 && !found.fd_closing
            found.fd_readers += 1
            pinned_fd = found.fd
            touch_fd_node_locked(found)
          end
        end
      end

      if found = node
        return complete_mapped_disk_read(path, block_idx, found, pinned_fd, dpath, expected_size, expected_epoch, store_in_ram_up_to: store_in_ram_up_to)
      end
      nil
    end

    private def write_disk(
      disk_key : String,
      path_hash : String,
      path : String,
      block_idx : Int64,
      data : Bytes,
      expected_epoch : EpochSnapshot? = nil,
    ) : Nil
      size = data.size.to_i64
      return if size > @max_disk_bytes || !disk_enabled?

      epoch = expected_epoch || current_mutation_epoch(path)

      dpath = disk_path_for(disk_key)
      parent = File.dirname(dpath)
      unless Dir.exists?(parent)
        begin
          Dir.mkdir_p(parent)
        rescue File::AlreadyExistsError
          return unless Dir.exists?(parent)
        end
      end
      tmp = "#{dpath}.tmp.#{Random::Secure.hex(6)}"

      begin
        File.open(tmp, "wb") do |f|
          f.write(data) unless data.empty?
        end
      rescue
        File.delete?(tmp)
        return
      end

      to_unlink = [] of String
      fds_to_close = [] of Int32
      stale = false
      @mutex.synchronize do
        if !epoch_matches?(path, epoch)
          stale = true
        else
          begin
            File.rename(tmp, dpath)
          rescue
            stale = true
          end

          unless stale
            if existing = @disk_entries.delete(disk_key)
              dummy_unlink = [] of String
              remove_disk_node_locked(existing, dummy_unlink, fds_to_close, remove_from_path_map: true, unlink_file: false)
            end

            while @disk_used_bytes + size > @max_disk_bytes && (head = @disk_head)
              @disk_entries.delete(head.disk_key)
              remove_disk_node_locked(head, to_unlink, fds_to_close, remove_from_path_map: true)
              @evictions.add(1_i64)
            end

            node = DiskNode.new(disk_key, path_hash, path, block_idx, dpath, size)
            @disk_entries[disk_key] = node
            dmap = @disk_by_path[path] ||= Hash(Int64, DiskNode).new
            dmap[block_idx] = node
            @last_disk_path = path
            @last_disk_map = dmap
            append_disk_node_locked(node)
            @disk_used_bytes += size
          end
        end
      end

      fds_to_close.each { |fd| close_fd(fd) }

      if stale
        File.delete?(tmp)
        return
      end

      to_unlink.each { |p| File.delete?(p) }
    end

    @[AlwaysInline]
    private def copy_bytes(slice : Bytes) : Bytes
      return Bytes.empty if slice.empty?
      copy = alloc_bytes_uninit(slice.size)
      Intrinsics.memcpy(copy.to_unsafe.as(Void*), slice.to_unsafe.as(Void*), slice.size.to_u64, false)
      copy
    end
  end

  # Short alias for `CachingObjectStore`.
  alias Caching = CachingObjectStore
end
