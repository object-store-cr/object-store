module ObjectStore
  # Seekable read-only `IO` backed by `ObjectStore#head_size` and
  # `ObjectStore#get_range`, with a block-aligned read-ahead LRU cache.
  #
  # Allows random-access readers (such as columnar formats, archives, or indexed
  # binary files) to seek directly to footers and read targeted byte ranges from
  # remote object stores (S3, GCS, Azure, HTTP) without downloading or buffering
  # entire objects in RAM.
  #
  # Large reads spanning more than `chunk_size` bytes whose starting chunk is
  # not cached issue a single direct `#get_range` call to avoid multiple
  # sequential network round-trips.
  #
  # ```
  # store = ObjectStore::MemoryObjectStore.new
  # store.put("archive.bin", ("A" * 1024 + "FOOTER").to_slice)
  #
  # io = ObjectStore::RangeReadIO.new(store, "archive.bin", chunk_size: 256, max_cached_chunks: 4)
  # begin
  #   io.seek(-6, IO::Seek::End)
  #   footer = Bytes.new(6)
  #   io.read_fully(footer)
  #   String.new(footer) # => "FOOTER"
  # ensure
  #   io.close
  # end
  # ```
  class RangeReadIO < IO
    # Default aligned read-ahead chunk size (256 KiB).
    DEFAULT_CHUNK_SIZE = 256 * 1024

    # Default maximum number of cached chunks per reader (16 × 256 KiB = 4 MiB).
    DEFAULT_MAX_CACHED_CHUNKS = 16

    # Backing `ObjectStore` used for range reads.
    getter store : ObjectStore

    # Object path within `#store`.
    getter path : String

    # Total size of the object in bytes.
    getter size : Int64

    # Aligned read-ahead chunk size in bytes.
    getter chunk_size : Int32

    # Maximum number of chunks retained in this reader's per-instance LRU cache.
    getter max_cached_chunks : Int32

    # Total number of `ObjectStore#get_range` calls issued by this reader.
    getter range_fetch_count : Int64 = 0_i64

    # Total number of chunk reads served from this reader's LRU cache.
    getter cache_hit_count : Int64 = 0_i64

    @pos : Int64 = 0_i64
    @closed : Bool = false
    @cache : Hash(Int64, Bytes)

    # Creates a seekable `RangeReadIO` for *path* in *store*.
    #
    # If *size* is omitted, `store.head_size(path)` is queried once to determine
    # the object length. Raises `ArgumentError` if *chunk_size* is non-positive
    # or *max_cached_chunks* / *size* is negative.
    def initialize(
      @store : ObjectStore,
      @path : String,
      size : Int64? = nil,
      @chunk_size : Int32 = DEFAULT_CHUNK_SIZE,
      @max_cached_chunks : Int32 = DEFAULT_MAX_CACHED_CHUNKS,
    )
      raise ArgumentError.new("chunk_size must be positive, got #{@chunk_size}") if @chunk_size <= 0
      raise ArgumentError.new("max_cached_chunks must be non-negative, got #{@max_cached_chunks}") if @max_cached_chunks < 0
      resolved_size = size || @store.head_size(@path)
      raise ArgumentError.new("size must be non-negative, got #{resolved_size}") if resolved_size < 0_i64
      @size = resolved_size
      @cache = Hash(Int64, Bytes).new
    end

    # Returns the current read offset in bytes.
    def pos : Int64
      @pos
    end

    # Sets the read offset to *value* bytes from the start of the object.
    #
    # Raises `ArgumentError` if *value* is negative.
    def pos=(value : Int) : Int64
      check_open
      target = value.to_i64
      raise ArgumentError.new("Negative pos: #{target}") if target < 0_i64
      @pos = target
    end

    # Moves the read position by *offset* relative to *whence*
    # (`IO::Seek::Set`, `IO::Seek::Current`, or `IO::Seek::End`) and returns
    # the new position.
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

    # Resets the read position to `0` and returns `self`.
    def rewind : self
      check_open
      @pos = 0_i64
      self
    end

    # Advances the read position by *bytes_count* bytes.
    #
    # Raises `ArgumentError` if *bytes_count* is negative or `IO::EOFError` if
    # skipping would move past `#size`.
    def skip(bytes_count : Int) : Nil
      check_open
      raise ArgumentError.new("Negative skip count: #{bytes_count}") if bytes_count < 0
      return if bytes_count == 0
      raise IO::EOFError.new if @pos >= @size || bytes_count > (@size - @pos)
      @pos += bytes_count.to_i64
    end

    # Moves the read position to `#size` (EOF).
    def skip_to_end : Nil
      check_open
      @pos = @size
    end

    # Returns `true` if `#close` has been called.
    def closed? : Bool
      @closed
    end

    # Closes this reader and clears its cached chunks.
    def close : Nil
      return if @closed
      @closed = true
      @cache.clear
    end

    # Returns the number of chunks currently held in this reader's LRU cache.
    def cached_chunks : Int32
      @cache.size
    end

    # Reads and returns the next byte, or `nil` at EOF.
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

    # Reads up to `slice.size` bytes into *slice* and returns the number of
    # bytes read (`0` at EOF).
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

    # Always raises `IO::Error` because `RangeReadIO` is read-only.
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
