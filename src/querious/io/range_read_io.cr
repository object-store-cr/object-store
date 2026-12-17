module Querious
  module IOStore
    # Seekable read-only `IO` backed by `ObjectStore#head_size` and
    # `ObjectStore#get_range`, with a block-aligned read-ahead LRU cache.
    #
    # Allows columnar readers (Parquet, Vortex, Arrow IPC, TieredTable) to seek
    # directly to footers and read projected column ranges from remote object
    # stores (S3, HTTP) without downloading or buffering entire objects in RAM.
    class RangeReadIO < IO
      DEFAULT_CHUNK_SIZE        = 256 * 1024 # 256 KiB
      DEFAULT_MAX_CACHED_CHUNKS = 16         # 4 MiB default per-reader LRU cache

      getter store : ObjectStore
      getter path : String
      getter size : Int64
      getter chunk_size : Int32
      getter max_cached_chunks : Int32
      getter range_fetch_count : Int64 = 0_i64
      getter cache_hit_count : Int64 = 0_i64

      @pos : Int64 = 0_i64
      @closed : Bool = false
      @cache : Hash(Int64, Bytes)

      def initialize(
        @store : ObjectStore,
        @path : String,
        size : Int64? = nil,
        @chunk_size : Int32 = DEFAULT_CHUNK_SIZE,
        @max_cached_chunks : Int32 = DEFAULT_MAX_CACHED_CHUNKS,
      )
        raise ArgumentError.new("chunk_size must be positive, got #{@chunk_size}") if @chunk_size <= 0
        raise ArgumentError.new("max_cached_chunks must be non-negative, got #{@max_cached_chunks}") if @max_cached_chunks < 0
        @size = size || @store.head_size(@path)
        @cache = Hash(Int64, Bytes).new
      end

      def pos : Int64
        @pos
      end

      def pos=(value : Int) : Int64
        check_open
        target = value.to_i64
        raise ArgumentError.new("Negative pos: #{target}") if target < 0_i64
        @pos = target
      end

      def seek(offset : Int, whence : IO::Seek = IO::Seek::Set) : Int64
        check_open
        target = case whence
                 when IO::Seek::Set
                   offset.to_i64
                 when IO::Seek::Current
                   @pos + offset.to_i64
                 when IO::Seek::End
                   @size + offset.to_i64
                 else
                   raise ArgumentError.new("Unsupported IO::Seek whence: #{whence}")
                 end
        self.pos = target
      end

      def rewind : self
        check_open
        @pos = 0_i64
        self
      end

      def skip(bytes_count : Int) : Nil
        check_open
        raise ArgumentError.new("Negative skip count: #{bytes_count}") if bytes_count < 0
        target = @pos + bytes_count.to_i64
        raise IO::EOFError.new if target > @size
        @pos = target
      end

      def skip_to_end : Nil
        check_open
        @pos = @size
      end

      def closed? : Bool
        @closed
      end

      def close : Nil
        return if @closed
        @closed = true
        @cache.clear
      end

      def cached_chunks : Int32
        @cache.size
      end

      def read_byte : UInt8?
        check_open
        return nil if @pos >= @size
        chunk_idx = @pos // @chunk_size.to_i64
        chunk_offset = (@pos % @chunk_size.to_i64).to_i32
        chunk = fetch_chunk(chunk_idx)
        return nil if chunk_offset >= chunk.size
        @pos += 1_i64
        chunk.to_unsafe[chunk_offset]
      end

      def read(slice : Bytes) : Int32
        check_open
        return 0 if slice.empty? || @pos >= @size

        to_read = Math.min(slice.size.to_i64, @size - @pos).to_i32
        return 0 if to_read <= 0

        # For large reads spanning more than one chunk where the starting chunk
        # is not already cached, issue a single direct range GET to avoid
        # multiple sequential network round-trips.
        first_chunk_idx = @pos // @chunk_size.to_i64
        if to_read > @chunk_size && !@cache.has_key?(first_chunk_idx)
          data = @store.get_range(@path, @pos, to_read.to_i64)
          @range_fetch_count += 1_i64
          actual = Math.min(data.size, to_read)
          if actual > 0
            data[0, actual].copy_to(slice[0, actual])
            @pos += actual.to_i64
          end
          return actual
        end

        copied = 0
        while copied < to_read
          cur_pos = @pos + copied.to_i64
          chunk_idx = cur_pos // @chunk_size.to_i64
          chunk_offset = (cur_pos % @chunk_size.to_i64).to_i32
          chunk = fetch_chunk(chunk_idx)
          available = chunk.size - chunk_offset
          break if available <= 0

          n = Math.min(to_read - copied, available)
          chunk[chunk_offset, n].copy_to(slice[copied, n])
          copied += n
        end

        @pos += copied.to_i64
        copied
      end

      def write(slice : Bytes) : Nil
        raise IO::Error.new("RangeReadIO is read-only")
      end

      private def fetch_chunk(chunk_idx : Int64) : Bytes
        if @max_cached_chunks > 0
          if cached = @cache.delete(chunk_idx)
            # Re-insert at tail to maintain LRU order.
            @cache[chunk_idx] = cached
            @cache_hit_count += 1_i64
            return cached
          end
        end

        chunk_start = chunk_idx * @chunk_size.to_i64
        return Bytes.empty if chunk_start >= @size
        fetch_len = Math.min(@chunk_size.to_i64, @size - chunk_start)
        data = @store.get_range(@path, chunk_start, fetch_len)
        @range_fetch_count += 1_i64

        if @max_cached_chunks > 0
          while @cache.size >= @max_cached_chunks
            @cache.shift
          end
          @cache[chunk_idx] = data
        end

        data
      end
    end
  end
end
