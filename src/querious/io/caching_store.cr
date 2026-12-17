require "digest/sha256"
require "file_utils"
require "random/secure"
require "./object_store"
require "./range_read_io"

module Querious
  module IOStore
    # Shared, thread-safe Two-Tier (RAM + optional local NVMe disk) caching
    # `ObjectStore` wrapper.
    #
    # Designed to wrap remote stores (e.g. `S3ObjectStore`, `HttpObjectStore`)
    # and be shared across all queries and `RangeReadIO` opens so closing a
    # reader does not discard hot Parquet/Vortex footers, column blocks,
    # companion `.cidx`/`.fts` sidecars, or `head_size` metadata.
    #
    # Caches three kinds of data:
    # 1. `head_size(path)` in a bounded LRU (eliminating repeated `HEAD` RPCs).
    # 2. Whole small objects (`get` / `get_if_exists` up to `max_object_cache_bytes`)
    #    with configurable `metadata_ttl` for mutable metadata paths (e.g.
    #    `_manifest/latest.json`) and permanent caching for immutable data/index paths.
    # 3. Aligned byte ranges (`get_range` in `block_size` blocks, default 256 KiB)
    #    in an in-memory LRU and an optional local NVMe disk cache directory
    #    (`disk_cache_dir`, `max_disk_bytes`) using deterministic SHA-256 keys,
    #    atomic temp+rename writes, and LRU byte eviction.
    class CachingObjectStore
      include ObjectStore

      DEFAULT_BLOCK_SIZE             = 256 * 1024                  # 256 KiB
      DEFAULT_MAX_MEMORY_BYTES       = 256_i64 * 1024 * 1024       # 256 MiB
      DEFAULT_MAX_OBJECT_CACHE_BYTES = 4_i64 * 1024 * 1024         # 4 MiB
      DEFAULT_MAX_DISK_BYTES         = 4_i64 * 1024 * 1024 * 1024  # 4 GiB
      DEFAULT_MAX_HEAD_ENTRIES       = 16_384
      DEFAULT_METADATA_TTL           = 2.seconds

      private WHOLE_OBJECT_BLOCK_IDX = -1_i64

      private record MemKey, path : String, block_idx : Int64
      private record MemEntry, data : Bytes, expires_at : Time::Instant?
      private record HeadEntry, size : Int64, expires_at : Time::Instant?
      private record DiskEntry, path : String?, disk_path : String, size : Int64

      private class InFlightBlock
        @mutex = Mutex.new
        @done = false
        @data : Bytes? = nil
        @error : Exception? = nil
        @waiters = [] of Channel(Nil)

        def wait : Bytes
          ch : Channel(Nil)? = nil
          @mutex.synchronize do
            if @done
              if err = @error
                raise err
              end
              return @data.not_nil!
            end
            c = Channel(Nil).new(1)
            @waiters << c
            ch = c
          end
          ch.not_nil!.receive
          @mutex.synchronize do
            if err = @error
              raise err
            end
            @data.not_nil!
          end
        end

        def finish(data : Bytes) : Nil
          waiters = @mutex.synchronize do
            return if @done
            @done = true
            @data = data
            w = @waiters.dup
            @waiters.clear
            w
          end
          waiters.each(&.send(nil))
        end

        def fail(ex : Exception) : Nil
          waiters = @mutex.synchronize do
            return if @done
            @done = true
            @error = ex
            w = @waiters.dup
            @waiters.clear
            w
          end
          waiters.each(&.send(nil))
        end
      end

      getter inner : ObjectStore
      getter block_size : Int32
      getter max_memory_bytes : Int64
      getter max_object_cache_bytes : Int64
      getter disk_cache_dir : String?
      getter max_disk_bytes : Int64
      getter max_head_entries : Int32
      getter metadata_ttl : Time::Span
      getter never_cache_matcher : Proc(String, Bool)?

      @mutable_path_matcher : Proc(String, Bool)?
      @mutex = Mutex.new
      @mutation_epoch : UInt64 = 0_u64
      @head_cache = Hash(String, HeadEntry).new
      @mem_cache = Hash(MemKey, MemEntry).new
      @path_keys = Hash(String, Set(Int64)).new
      @in_flight_blocks = Hash(MemKey, InFlightBlock).new
      @memory_used_bytes = 0_i64

      @disk_entries = Hash(String, DiskEntry).new
      @path_disk_keys = Hash(String, Set(String)).new
      @disk_used_bytes = 0_i64

      @cache_hits = Atomic(Int64).new(0_i64)
      @cache_misses = Atomic(Int64).new(0_i64)
      @disk_hits = Atomic(Int64).new(0_i64)
      @evictions = Atomic(Int64).new(0_i64)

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
      )
        raise ArgumentError.new("block_size must be positive, got #{@block_size}") if @block_size <= 0
        raise ArgumentError.new("max_memory_bytes must be non-negative, got #{@max_memory_bytes}") if @max_memory_bytes < 0_i64
        raise ArgumentError.new("max_object_cache_bytes must be non-negative, got #{@max_object_cache_bytes}") if @max_object_cache_bytes < 0_i64
        raise ArgumentError.new("max_disk_bytes must be non-negative, got #{@max_disk_bytes}") if @max_disk_bytes < 0_i64
        raise ArgumentError.new("max_head_entries must be non-negative, got #{@max_head_entries}") if @max_head_entries < 0

        if dir = @disk_cache_dir
          init_disk_cache(dir)
        end
      end

      def cache_hits : Int64
        @cache_hits.get
      end

      def cache_misses : Int64
        @cache_misses.get
      end

      def disk_hits : Int64
        @disk_hits.get
      end

      def evictions : Int64
        @evictions.get
      end

      def memory_used_bytes : Int64
        @mutex.synchronize { @memory_used_bytes }
      end

      def disk_used_bytes : Int64
        @mutex.synchronize { @disk_used_bytes }
      end

      def head_cache_size : Int32
        @mutex.synchronize { @head_cache.size }
      end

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
        epoch = current_mutation_epoch
        size = @inner.head_size(path)
        store_head(path, size, expected_epoch: epoch)
        size
      end

      def get(path : String) : Bytes
        if never_cache_path?(path)
          @cache_misses.add(1_i64)
          return @inner.get(path)
        end

        key = MemKey.new(path, WHOLE_OBJECT_BLOCK_IDX)
        if cached = lookup_mem(key)
          @cache_hits.add(1_i64)
          return copy_bytes(cached)
        end

        immutable = !mutable_path?(path)
        epoch = current_mutation_epoch
        if immutable && disk_enabled?
          disk_key = object_disk_key(path)
          if disk_data = read_disk(disk_key, path)
            @disk_hits.add(1_i64)
            @cache_hits.add(1_i64)
            store_head(path, disk_data.size.to_i64, expected_epoch: epoch)
            if disk_data.size.to_i64 <= @max_object_cache_bytes
              store_mem(key, disk_data, nil, expected_epoch: epoch)
            end
            return copy_bytes(disk_data)
          end
        end

        @cache_misses.add(1_i64)
        data = @inner.get(path)
        cache_whole_object(path, data, immutable, expected_epoch: epoch)
        data
      end

      def get_if_exists(path : String) : Bytes?
        if never_cache_path?(path)
          @cache_misses.add(1_i64)
          return @inner.get_if_exists(path)
        end

        key = MemKey.new(path, WHOLE_OBJECT_BLOCK_IDX)
        if cached = lookup_mem(key)
          @cache_hits.add(1_i64)
          return copy_bytes(cached)
        end

        immutable = !mutable_path?(path)
        epoch = current_mutation_epoch
        if immutable && disk_enabled?
          disk_key = object_disk_key(path)
          if disk_data = read_disk(disk_key, path)
            @disk_hits.add(1_i64)
            @cache_hits.add(1_i64)
            store_head(path, disk_data.size.to_i64, expected_epoch: epoch)
            if disk_data.size.to_i64 <= @max_object_cache_bytes
              store_mem(key, disk_data, nil, expected_epoch: epoch)
            end
            return copy_bytes(disk_data)
          end
        end

        @cache_misses.add(1_i64)
        data = @inner.get_if_exists(path)
        return nil unless data
        cache_whole_object(path, data, immutable, expected_epoch: epoch)
        data
      end

      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        return Bytes.empty if length <= 0_i64
        if never_cache_path?(path)
          @cache_misses.add(1_i64)
          return @inner.get_range(path, offset, length)
        end

        start = offset < 0_i64 ? 0_i64 : offset

        # Fast path: serve directly if the whole object is already cached in RAM.
        whole_key = MemKey.new(path, WHOLE_OBJECT_BLOCK_IDX)
        if whole = lookup_mem(whole_key)
          @cache_hits.add(1_i64)
          return Bytes.empty if start >= whole.size.to_i64
          avail = whole.size.to_i64 - start
          actual_len = Math.min(length, avail).to_i32
          return copy_bytes(whole[start.to_i32, actual_len])
        end

        bsize = @block_size.to_i64
        first_block = start // bsize
        end_pos = (length - 1_i64 > Int64::MAX - start) ? Int64::MAX : (start + length - 1_i64)
        last_block = end_pos // bsize
        immutable = !mutable_path?(path)

        # Single-block fast path avoids intermediate IO::Memory allocation.
        if first_block == last_block
          block_data = fetch_block(path, first_block, immutable)
          in_block_off = (start - first_block * bsize).to_i32
          return Bytes.empty if in_block_off >= block_data.size
          avail = (block_data.size - in_block_off).to_i64
          actual_len = Math.min(length, avail).to_i32
          return copy_bytes(block_data[in_block_off, actual_len])
        end

        out = IO::Memory.new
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
          out.write(block_data[in_block_off, take])
          cur_pos += take.to_i64
          remaining -= take.to_i64

          # Short block indicates EOF; do not request subsequent blocks.
          break if block_data.size < @block_size
          block_idx += 1_i64
        end

        out.to_slice
      end

      def open_read_io(path : String) : IO
        RangeReadIO.new(self, path, chunk_size: @block_size)
      end

      def put(path : String, data : Bytes) : Nil
        @inner.put(path, data)
        invalidate(path)
      end

      def put_if_absent(path : String, data : Bytes) : Bool
        created = @inner.put_if_absent(path, data)
        invalidate(path)
        created
      end

      def delete(path : String) : Nil
        @inner.delete(path)
        invalidate(path)
      end

      def delete_many(paths : Array(String)) : Int32
        deleted = @inner.delete_many(paths)
        paths.each { |p| invalidate(p) }
        deleted
      end

      def list(prefix : String = "") : Array(String)
        @inner.list(prefix)
      end

      def exists?(path : String) : Bool
        @inner.exists?(path)
      end

      # Removes all cached head_size, RAM, and NVMe disk entries for `path`
      # in O(cached blocks for path) time without hashing under `@mutex`.
      def invalidate(path : String) : Nil
        to_unlink = [] of String
        obj_dkey = disk_enabled? ? object_disk_key(path) : nil

        @mutex.synchronize do
          @mutation_epoch &+= 1_u64
          @head_cache.delete(path)
          @in_flight_blocks.reject! { |k, _| k.path == path }

          if block_indices = @path_keys.delete(path)
            block_indices.each do |bidx|
              if removed = @mem_cache.delete(MemKey.new(path, bidx))
                @memory_used_bytes -= removed.data.size.to_i64
              end
            end
          end

          if disk_keys = @path_disk_keys.delete(path)
            disk_keys.each do |dkey|
              if entry = @disk_entries.delete(dkey)
                @disk_used_bytes -= entry.size
                to_unlink << entry.disk_path
              end
            end
          end

          # Also remove a warm-start whole-object disk entry if not yet mapped in @path_disk_keys.
          if dkey = obj_dkey
            if entry = @disk_entries.delete(dkey)
              @disk_used_bytes -= entry.size
              to_unlink << entry.disk_path
            end
          end
        end

        to_unlink.each { |p| File.delete?(p) }
      end

      # Clears all cached entries from RAM and NVMe disk.
      def clear : Nil
        to_unlink = [] of String
        @mutex.synchronize do
          @mutation_epoch &+= 1_u64
          @head_cache.clear
          @mem_cache.clear
          @path_keys.clear
          @in_flight_blocks.clear
          @memory_used_bytes = 0_i64

          @disk_entries.each_value { |entry| to_unlink << entry.disk_path }
          @disk_entries.clear
          @path_disk_keys.clear
          @disk_used_bytes = 0_i64
        end
        to_unlink.each { |p| File.delete?(p) }
      end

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

      private def current_mutation_epoch : UInt64
        @mutex.synchronize { @mutation_epoch }
      end

      private def disk_enabled? : Bool
        !@disk_cache_dir.nil? && @max_disk_bytes > 0_i64
      end

      private def expires_at_for(immutable : Bool) : {Bool, Time::Instant?}
        return {true, nil} if immutable
        return {false, nil} if @metadata_ttl <= Time::Span::ZERO
        {true, Time.instant + @metadata_ttl}
      end

      private def fetch_block(path : String, block_idx : Int64, immutable : Bool) : Bytes
        key = MemKey.new(path, block_idx)
        leader = false
        flight : InFlightBlock? = nil
        epoch = 0_u64

        cached_hit : Bytes? = @mutex.synchronize do
          if @max_memory_bytes > 0_i64
            if entry = @mem_cache.delete(key)
              if (exp = entry.expires_at) && Time.instant >= exp
                @memory_used_bytes -= entry.data.size.to_i64
                remove_path_key_locked(key)
              else
                @mem_cache[key] = entry
                break entry.data
              end
            end
          end

          if existing = @in_flight_blocks[key]?
            flight = existing
          else
            f = InFlightBlock.new
            @in_flight_blocks[key] = f
            flight = f
            leader = true
            epoch = @mutation_epoch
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

        f = flight.not_nil!
        begin
          if immutable && disk_enabled?
            dkey = block_disk_key(path, block_idx)
            if disk_data = read_disk(dkey, path)
              @disk_hits.add(1_i64)
              @cache_hits.add(1_i64)
              store_mem(key, disk_data, nil, expected_epoch: epoch)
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
              store_mem(key, copy_bytes(data), expires_at, expected_epoch: epoch)
            end
            if immutable && disk_enabled?
              write_disk(block_disk_key(path, block_idx), path, data, expected_epoch: epoch)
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

      private def cache_whole_object(path : String, data : Bytes, immutable : Bool, expected_epoch : UInt64? = nil) : Nil
        store_head(path, data.size.to_i64, expected_epoch: expected_epoch)
        return if data.size.to_i64 > @max_object_cache_bytes

        should_cache, expires_at = expires_at_for(immutable)
        if should_cache
          key = MemKey.new(path, WHOLE_OBJECT_BLOCK_IDX)
          store_mem(key, copy_bytes(data), expires_at, expected_epoch: expected_epoch)
        end
        if immutable && disk_enabled?
          write_disk(object_disk_key(path), path, data, expected_epoch: expected_epoch)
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

      private def store_head(path : String, size : Int64, expected_epoch : UInt64? = nil) : Nil
        return if @max_head_entries <= 0
        should_cache, expires_at = expires_at_for(!mutable_path?(path))
        return unless should_cache

        @mutex.synchronize do
          return if expected_epoch && @mutation_epoch != expected_epoch
          @head_cache.delete(path)
          while @head_cache.size >= @max_head_entries
            @head_cache.shift
            @evictions.add(1_i64)
          end
          @head_cache[path] = HeadEntry.new(size, expires_at)
        end
      end

      private def lookup_mem(key : MemKey) : Bytes?
        return nil if @max_memory_bytes <= 0_i64
        @mutex.synchronize do
          entry = @mem_cache.delete(key)
          return nil unless entry
          if exp = entry.expires_at
            if Time.instant >= exp
              @memory_used_bytes -= entry.data.size.to_i64
              remove_path_key_locked(key)
              return nil
            end
          end
          @mem_cache[key] = entry
          entry.data
        end
      end

      private def store_mem(key : MemKey, data : Bytes, expires_at : Time::Instant?, expected_epoch : UInt64? = nil) : Nil
        size = data.size.to_i64
        return if @max_memory_bytes <= 0_i64 || size > @max_memory_bytes

        @mutex.synchronize do
          return if expected_epoch && @mutation_epoch != expected_epoch
          if existing = @mem_cache.delete(key)
            @memory_used_bytes -= existing.data.size.to_i64
          end

          while @memory_used_bytes + size > @max_memory_bytes && !@mem_cache.empty?
            evicted_key, evicted_entry = @mem_cache.shift
            @memory_used_bytes -= evicted_entry.data.size.to_i64
            remove_path_key_locked(evicted_key)
            @evictions.add(1_i64)
          end

          @mem_cache[key] = MemEntry.new(data, expires_at)
          @memory_used_bytes += size
          set = @path_keys[key.path] ||= Set(Int64).new
          set.add(key.block_idx)
        end
      end

      private def remove_path_key_locked(key : MemKey) : Nil
        if set = @path_keys[key.path]?
          set.delete(key.block_idx)
          @path_keys.delete(key.path) if set.empty?
        end
      end

      private def object_disk_key(path : String) : String
        Digest::SHA256.hexdigest("obj\0#{path}")
      end

      private def block_disk_key(path : String, block_idx : Int64) : String
        Digest::SHA256.hexdigest("blk\0#{@block_size}\0#{block_idx}\0#{path}")
      end

      private def disk_path_for(disk_key : String) : String
        dir = @disk_cache_dir.not_nil!
        File.join(dir, disk_key[0, 2], "#{disk_key}.bin")
      end

      private def init_disk_cache(dir : String) : Nil
        Dir.mkdir_p(dir)
        discovered = [] of {Time, String, String, Int64}

        Dir.each_child(dir) do |entry|
          sub = File.join(dir, entry)
          if File.directory?(sub)
            Dir.each_child(sub) do |fname|
              full = File.join(sub, fname)
              if fname.includes?(".tmp.")
                File.delete?(full)
              elsif fname.ends_with?(".bin")
                if info = File.info?(full)
                  dkey = fname.rchop(".bin")
                  discovered << {info.modification_time, dkey, full, info.size.to_i64}
                end
              end
            end
          elsif entry.includes?(".tmp.")
            File.delete?(sub)
          end
        end

        # Oldest modified first (LRU head) -> newest last (MRU tail).
        discovered.sort_by!(&.[0])
        to_unlink = [] of String

        @mutex.synchronize do
          discovered.each do |_, dkey, full, sz|
            @disk_entries[dkey] = DiskEntry.new(nil, full, sz)
            @disk_used_bytes += sz
          end

          while @disk_used_bytes > @max_disk_bytes && !@disk_entries.empty?
            _, evicted = @disk_entries.shift
            @disk_used_bytes -= evicted.size
            to_unlink << evicted.disk_path
            @evictions.add(1_i64)
          end
        end

        to_unlink.each { |p| File.delete?(p) }
      end

      private def read_disk(disk_key : String, path : String) : Bytes?
        dpath = @mutex.synchronize do
          if entry = @disk_entries[disk_key]?
            entry.disk_path
          else
            nil
          end
        end
        return nil unless dpath

        data = begin
          File.read(dpath).to_slice
        rescue File::NotFoundError | IO::Error
          @mutex.synchronize do
            if removed = @disk_entries.delete(disk_key)
              @disk_used_bytes -= removed.size
              remove_disk_path_key_locked(removed.path, disk_key)
            end
          end
          return nil
        end

        @mutex.synchronize do
          if entry = @disk_entries.delete(disk_key)
            updated = entry.path ? entry : DiskEntry.new(path, entry.disk_path, entry.size)
            @disk_entries[disk_key] = updated
            set = @path_disk_keys[path] ||= Set(String).new
            set.add(disk_key)
          end
        end

        data
      end

      private def write_disk(disk_key : String, path : String, data : Bytes, expected_epoch : UInt64? = nil) : Nil
        size = data.size.to_i64
        return if size > @max_disk_bytes || !disk_enabled?

        epoch = expected_epoch || @mutex.synchronize { @mutation_epoch }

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
        stale = false
        @mutex.synchronize do
          if @mutation_epoch != epoch
            stale = true
          else
            begin
              File.rename(tmp, dpath)
            rescue
              stale = true
            end

            unless stale
              if existing = @disk_entries.delete(disk_key)
                @disk_used_bytes -= existing.size
                remove_disk_path_key_locked(existing.path, disk_key)
              end

              while @disk_used_bytes + size > @max_disk_bytes && !@disk_entries.empty?
                evicted_key, evicted_entry = @disk_entries.shift
                @disk_used_bytes -= evicted_entry.size
                remove_disk_path_key_locked(evicted_entry.path, evicted_key)
                to_unlink << evicted_entry.disk_path
                @evictions.add(1_i64)
              end

              @disk_entries[disk_key] = DiskEntry.new(path, dpath, size)
              @disk_used_bytes += size
              set = @path_disk_keys[path] ||= Set(String).new
              set.add(disk_key)
            end
          end
        end

        if stale
          File.delete?(tmp)
          return
        end

        to_unlink.each { |p| File.delete?(p) }
      end

      private def remove_disk_path_key_locked(path : String?, disk_key : String) : Nil
        return unless path
        if set = @path_disk_keys[path]?
          set.delete(disk_key)
          @path_disk_keys.delete(path) if set.empty?
        end
      end

      private def copy_bytes(slice : Bytes) : Bytes
        return Bytes.empty if slice.empty?
        copy = Bytes.new(slice.size)
        slice.copy_to(copy)
        copy
      end
    end
  end
end
