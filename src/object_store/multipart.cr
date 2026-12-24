require "sync"

module ObjectStore
  # Streaming multipart upload handle returned by `ObjectStore#put_multipart`.
  #
  # Write payload chunks sequentially via `#put_part`, then call `#complete` to
  # finalize and publish the object, or `#abort` to discard in-progress parts.
  #
  # ```
  # store = ObjectStore::LocalObjectStore.new("/tmp/my-store")
  # store.put_multipart("exports/dump.ndjson") do |upload|
  #   upload.put_part(%({"id":1}\n).to_slice)
  #   upload.put_part(%({"id":2}\n).to_slice)
  # end
  # ```
  module MultipartUpload
    # Appends a chunk of bytes to the in-progress upload.
    #
    # Raises `IO::Error` if the upload has already been completed or aborted.
    abstract def put_part(data : Bytes) : Nil

    # Finalizes the upload and publishes the assembled object.
    #
    # Raises `IO::Error` if the upload is already closed.
    abstract def complete : Nil

    # Cancels the upload and releases any staged resources. Calling `#abort` on
    # an already-closed upload is a safe no-op.
    abstract def abort : Nil

    # Returns `true` if `#complete` or `#abort` has already been called.
    abstract def closed? : Bool
  end

  # Default `MultipartUpload` implementation that buffers parts in memory and
  # commits them via `ObjectStore#open_write` on `#complete`.
  #
  # Used by `ObjectStore#put_multipart` for stores that do not override it with
  # a native streaming upload (such as `MemoryObjectStore`).
  class BufferedMultipartUpload
    include MultipartUpload

    # Target object path in the backing store.
    getter path : String

    @store : ObjectStore
    @parts = [] of Bytes
    @mutex = Sync::Mutex.new
    @closed = Atomic(Bool).new(false)

    # Creates a buffered upload targeting *path* in *store*.
    def initialize(@store : ObjectStore, @path : String)
    end

    # Returns `true` if the upload has been completed or aborted.
    def closed? : Bool
      @closed.get
    end

    # Copies and buffers *data* as the next part.
    #
    # Raises `IO::Error` if the upload is already closed.
    def put_part(data : Bytes) : Nil
      @mutex.synchronize do
        raise IO::Error.new("MultipartUpload for #{@path.inspect} is already closed") if @closed.get
        return if data.empty?
        copy = Bytes.new(data.size)
        data.copy_to(copy)
        @parts << copy
      end
    end

    # Writes all buffered parts to the backing store via `ObjectStore#open_write`
    # and marks the upload closed.
    #
    # Raises `IO::Error` if the upload is already closed.
    def complete : Nil
      parts = @mutex.synchronize do
        raise IO::Error.new("MultipartUpload for #{@path.inspect} is already closed") if @closed.get
        @closed.set(true)
        p = @parts
        @parts = [] of Bytes
        p
      end

      @store.open_write(@path) do |io|
        parts.each { |chunk| io.write(chunk) }
      end
    end

    # Discards all buffered parts and marks the upload closed.
    def abort : Nil
      @mutex.synchronize do
        return if @closed.get
        @closed.set(true)
        @parts.clear
      end
    end
  end

  # Writable streaming `IO` adapter backed by any `MultipartUpload`.
  #
  # Buffers small writes up to `chunk_size` (default `DEFAULT_CHUNK_SIZE`,
  # 64 KiB) before emitting parts via `MultipartUpload#put_part`. Writes at
  # least `chunk_size` bytes when the internal buffer is empty are forwarded
  # directly without an extra copy.
  #
  # NOTE: `#close` clears the local buffer without calling `#flush` or
  # `MultipartUpload#complete`. Always call `#flush` before completing the
  # underlying upload.
  #
  # ```
  # store = ObjectStore::MemoryObjectStore.new
  # store.put_multipart("logs/events.csv") do |upload|
  #   io = ObjectStore::MultipartWriteIO.new(upload, chunk_size: 64 * 1024)
  #   begin
  #     io << "id,name\n"
  #     io << "1,alpha\n"
  #     io.flush
  #   ensure
  #     io.close
  #   end
  # end
  # ```
  class MultipartWriteIO < IO
    # Default internal write buffer threshold (64 KiB).
    DEFAULT_CHUNK_SIZE = 64 * 1024

    @upload : MultipartUpload
    @chunk_size : Int32
    @buf : IO::Memory
    @closed = false

    # Creates a `MultipartWriteIO` writing parts to *upload* in chunks of at
    # least *chunk_size* bytes.
    #
    # Raises `ArgumentError` if *chunk_size* is not positive.
    def initialize(@upload : MultipartUpload, @chunk_size : Int32 = DEFAULT_CHUNK_SIZE)
      raise ArgumentError.new("chunk_size must be positive, got #{@chunk_size}") if @chunk_size <= 0
      @buf = IO::Memory.new(Math.min(@chunk_size, 4096))
    end

    # Always raises `IO::Error` because `MultipartWriteIO` is write-only.
    def read(slice : Bytes) : Int32
      raise IO::Error.new("MultipartWriteIO is write-only")
    end

    # Writes *slice* into the buffer, flushing to the underlying
    # `MultipartUpload` once at least `chunk_size` bytes are buffered.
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

    # Emits any buffered bytes as a part via `MultipartUpload#put_part`.
    def flush : Nil
      check_open
      return if @buf.size == 0
      @upload.put_part(@buf.to_slice)
      @buf.clear
    end

    # Returns `true` if `#close` has been called.
    def closed? : Bool
      @closed
    end

    # Marks this `IO` closed and clears any unflushed buffer contents.
    #
    # Does not call `#flush` or `MultipartUpload#complete`.
    def close : Nil
      return if @closed
      @closed = true
      @buf.clear
    end
  end
end
