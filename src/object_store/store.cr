require "./multipart"

# Pluggable object/file storage interface (Rust `object_store` equivalent).
# Implement this module to connect S3, GCS, Azure Blob, HTTP, or custom stores.
module ObjectStore
  VERSION = "0.1.0"

  # Base error class for object store operations.
  class Error < Exception
  end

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

  # Pluggable object/file storage interface methods.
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
  # `O_CREAT | O_EXCL` / `link(2)`, synchronized check-and-set).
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
            if j == i + 1 && rel_start == 0_i64 && take == fetched.size
              results[orig_idx] = fetched
            else
              slice = Bytes.new(take)
              fetched[rel_start.to_i32, take].copy_to(slice)
              results[orig_idx] = slice
            end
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
      unless ObjectStore.etag_matches?(meta.e_tag, expected)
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
