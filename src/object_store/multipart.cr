require "sync"

module ObjectStore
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

    @store : ObjectStore
    @parts = [] of Bytes
    @mutex = Sync::Mutex.new
    @closed = Atomic(Bool).new(false)

    def initialize(@store : ObjectStore, @path : String)
    end

    def closed? : Bool
      @closed.get
    end

    def put_part(data : Bytes) : Nil
      @mutex.synchronize do
        raise IO::Error.new("MultipartUpload for #{@path.inspect} is already closed") if @closed.get
        return if data.empty?
        copy = Bytes.new(data.size)
        data.copy_to(copy)
        @parts << copy
      end
    end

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

    def abort : Nil
      @mutex.synchronize do
        return if @closed.get
        @closed.set(true)
        @parts.clear
      end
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
      raise ArgumentError.new("chunk_size must be positive, got #{@chunk_size}") if @chunk_size <= 0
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
end
