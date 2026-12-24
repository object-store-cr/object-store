require "./multipart"

# Pluggable object storage interface for Crystal (the Crystal counterpart to
# Rust's `object_store` crate).
#
# Include `ObjectStore` to implement custom storage backends or interact
# uniformly with built-in and companion drivers:
#
# - `MemoryObjectStore` (`ObjectStore::Memory`) — thread-safe in-memory store
# - `LocalObjectStore` (`ObjectStore::Local`) — crash-safe local filesystem store with optional `mmap` cache and I/O worker pool
# - `HttpObjectStore` (`ObjectStore::Http`) — HTTP/HTTPS store with `Range` reads, connection pooling, redirects, and retries
# - `CachingObjectStore` (`ObjectStore::Caching`) — transparent two-tier RAM + local disk caching wrapper
# - `ObjectStoreRegistry` (`ObjectStore::Registry`) — scheme-based URI router (`file://`, `mem://`, and registered remote/cloud schemes)
#
# Companion cloud shards (`object-store-s3`, `object-store-gcs`, and
# `object-store-azure`) implement this same interface.
#
# ```
# require "object-store"
#
# store = ObjectStore::MemoryObjectStore.new
# store.put("docs/hello.txt", "hello object-store".to_slice)
#
# meta = store.head("docs/hello.txt")
# meta.size # => 18
#
# slice = store.get_range("docs/hello.txt", offset: 6_i64, length: 12_i64)
# String.new(slice) # => "object-store"
# ```
module ObjectStore
  # Current version of the `object-store` shard.
  VERSION = "1.0.0"

  # Base error class for all `ObjectStore` operations.
  class Error < Exception
  end

  # Raised when a conditional write (`#put_if_absent`, `#put_opts` with
  # `PutMode::Create` or `PutMode.update`, `#copy_if_not_exists`) or conditional
  # read (`#get_opts` with `if_match:`) fails because the target precondition
  # was not satisfied.
  class PreconditionFailedError < Error
  end

  # Raised when a requested object does not exist in an `ObjectStore`.
  class NotFoundError < Error
  end

  # Raised when a conditional read (`#get_opts` with `if_none_match:`) indicates
  # that the object's ETag matches the caller's ETag (equivalent to HTTP 304 Not
  # Modified).
  class NotModifiedError < Error
  end

  # Metadata describing a stored object (analogous to Rust's
  # `object_store::ObjectMeta`).
  #
  # Returned by `#head`, `#put_opts`, and inside `ListResult#objects` from
  # `#list_with_delimiter`.
  struct ObjectMeta
    # Logical key/path of the object within its store.
    getter path : String

    # Size of the object in bytes.
    getter size : Int64

    # Last modification timestamp, if reported by the backend.
    getter last_modified : Time?

    # Entity tag (ETag) identifying the object's version/content, if available.
    getter e_tag : String?

    # Backend-specific version identifier (e.g., S3 `VersionId` or generation), if available.
    getter version : String?

    # Creates a new `ObjectMeta` describing an object at *path* of *size* bytes.
    def initialize(
      @path : String,
      @size : Int64,
      @last_modified : Time? = nil,
      @e_tag : String? = nil,
      @version : String? = nil,
    )
    end
  end

  # Conditional write mode for `ObjectStore#put_opts` (analogous to Rust's
  # `object_store::PutMode`).
  #
  # ```
  # store = ObjectStore::MemoryObjectStore.new
  #
  # # Create only if absent
  # meta = store.put_opts("state.json", %({"v":1}).to_slice, mode: ObjectStore::PutMode::Create)
  #
  # # Optimistic CAS update guarded by the previous ETag
  # next_meta = store.put_opts(
  #   "state.json",
  #   %({"v":2}).to_slice,
  #   mode: ObjectStore::PutMode.update(meta.e_tag.not_nil!),
  # )
  # ```
  struct PutMode
    # Discriminator for the write precondition strategy.
    enum Kind
      # Unconditionally create or overwrite the object.
      Overwrite
      # Create the object only if it does not already exist.
      Create
      # Overwrite the object only if its current ETag matches `PutMode#e_tag`.
      Update
    end

    # The selected write mode kind.
    getter kind : Kind

    # Required ETag when `#kind` is `Kind::Update`; `nil` otherwise.
    getter e_tag : String?

    # Creates a `PutMode` with the given *kind* and optional *e_tag*.
    #
    # Raises `ArgumentError` if *kind* is `Kind::Update` and *e_tag* is `nil` or empty.
    def initialize(@kind : Kind, @e_tag : String? = nil)
      if @kind.update? && (@e_tag.nil? || @e_tag.not_nil!.empty?)
        raise ArgumentError.new("PutMode.update requires a non-empty e_tag")
      end
    end

    # Returns an unconditional overwrite mode (`Kind::Overwrite`).
    def self.overwrite : PutMode
      new(Kind::Overwrite)
    end

    # Returns a create-if-absent mode (`Kind::Create`).
    def self.create : PutMode
      new(Kind::Create)
    end

    # Returns a compare-and-swap update mode (`Kind::Update`) requiring the
    # target object's current ETag to match *e_tag*.
    def self.update(e_tag : String) : PutMode
      new(Kind::Update, e_tag)
    end

    # Shorthand constant for `PutMode.overwrite`.
    Overwrite = PutMode.overwrite

    # Shorthand constant for `PutMode.create`.
    Create = PutMode.create

    # Returns `true` if this mode is `Kind::Overwrite`.
    def overwrite? : Bool
      @kind.overwrite?
    end

    # Returns `true` if this mode is `Kind::Create`.
    def create? : Bool
      @kind.create?
    end

    # Returns `true` if this mode is `Kind::Update`.
    def update? : Bool
      @kind.update?
    end
  end

  # Conditional read options for `ObjectStore#get_opts` (analogous to Rust's
  # `object_store::GetOptions`).
  #
  # ```
  # store = ObjectStore::MemoryObjectStore.new
  # meta = store.put_opts("config.json", "{}".to_slice)
  #
  # # Succeeds only if the object still has the expected ETag
  # data = store.get_opts("config.json", ObjectStore::GetOptions.new(if_match: meta.e_tag))
  #
  # # Raises ObjectStore::NotModifiedError if the object has not changed
  # begin
  #   store.get_opts("config.json", ObjectStore::GetOptions.new(if_none_match: meta.e_tag))
  # rescue ObjectStore::NotModifiedError
  #   # Cached copy is still fresh
  # end
  # ```
  struct GetOptions
    # Require the object's ETag to match this value, or raise `PreconditionFailedError`.
    getter if_match : String?

    # Require the object's ETag *not* to match this value, or raise `NotModifiedError`.
    getter if_none_match : String?

    # Creates a new `GetOptions` with optional *if_match* and *if_none_match* ETags.
    def initialize(
      @if_match : String? = nil,
      @if_none_match : String? = nil,
    )
    end
  end

  # Result of a `/`-delimited hierarchical listing from `#list_with_delimiter`.
  #
  # Contains direct child `#objects` immediately under the queried prefix along
  # with deduplicated `#common_prefixes` (ending in `"/"`) representing nested
  # directory-like prefixes.
  struct ListResult
    # Direct child objects at the current prefix level, sorted by `ObjectMeta#path`.
    getter objects : Array(ObjectMeta)

    # Unique child directory prefixes ending in `"/"`, sorted lexicographically.
    getter common_prefixes : Array(String)

    # Creates a new `ListResult` with *objects* and *common_prefixes*.
    def initialize(
      @objects : Array(ObjectMeta) = [] of ObjectMeta,
      @common_prefixes : Array(String) = [] of String,
    )
    end
  end

  # Compares two ETag strings tolerating optional surrounding double-quotes or
  # weak `W/` prefixes. Returns `true` unconditionally when *expected* is `"*"`.
  protected def self.etag_matches?(actual : String?, expected : String) : Bool
    return true if expected == "*"
    return false unless actual
    normalize_etag(actual) == normalize_etag(expected)
  end

  # Strips whitespace, optional weak `W/`/`w/` prefixes, and surrounding
  # double-quotes from *etag*.
  protected def self.normalize_etag(etag : String) : String
    s = etag.strip
    s = s[2..] if s.starts_with?("W/") || s.starts_with?("w/")
    if s.size >= 2 && s.starts_with?('"') && s.ends_with?('"')
      s[1..-2]
    else
      s
    end
  end

  # Default maximum gap in bytes (64 KiB) for coalescing adjacent or nearby
  # byte ranges in `#get_ranges`.
  DEFAULT_COALESCE_GAP = 64_i64 * 1024

  # Reads the full contents of the object at *path*.
  #
  # Raises `NotFoundError` if the object does not exist.
  abstract def get(path : String) : Bytes

  # Writes *data* to *path*, creating the object or overwriting any existing
  # object at that path.
  abstract def put(path : String, data : Bytes) : Nil

  # Lists all object keys starting with *prefix* in sorted lexicographical order.
  #
  # When *prefix* is empty, returns all keys in the store.
  abstract def list(prefix : String = "") : Array(String)

  # Returns `true` if an object exists at *path*, or `false` otherwise.
  abstract def exists?(path : String) : Bool

  # Deletes the object at *path*.
  #
  # Implementations treat deleting a non-existent path as a idempotent no-op.
  abstract def delete(path : String) : Nil

  # Single-RPC conditional fetch: returns the object's bytes if it exists, or
  # `nil` if not found, avoiding a preceding `#exists?` / `HEAD` round-trip.
  def get_if_exists(path : String) : Bytes?
    get(path)
  rescue NotFoundError | File::NotFoundError
    nil
  end

  # Atomic create-if-absent write: creates the object at *path* with *data* and
  # returns `true` only if *path* does not already exist; returns `false` if it
  # already exists without overwriting it.
  #
  # Concrete backends override this with native atomic compare-and-swap
  # semantics (e.g., `If-None-Match: *`, `File.link` / `O_CREAT | O_EXCL`, or
  # write-locked check-and-set).
  def put_if_absent(path : String, data : Bytes) : Bool
    return false if exists?(path)
    put(path, data)
    true
  end

  # Deletes all objects in *paths* and returns the number of deleted paths.
  #
  # Remote backends (such as `S3ObjectStore`) override this with batch or
  # concurrent delete APIs.
  def delete_many(paths : Array(String)) : Int32
    count = 0
    paths.each do |path|
      delete(path)
      count += 1
    end
    count
  end

  # Reads up to *length* bytes from *path* starting at *offset*.
  #
  # Negative *offset* values are clamped to `0`. Returns `Bytes.empty` if
  # *length* is non-positive or *offset* is at or past EOF. Raises
  # `NotFoundError` if *path* does not exist.
  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    data = get(path)
    return Bytes.empty if length <= 0_i64
    start = offset < 0_i64 ? 0_i64 : offset
    return Bytes.empty if start >= data.size.to_i64
    actual_len = Math.min(Math.min(length, data.size.to_i64 - start), Int32::MAX.to_i64).to_i32
    data[start.to_i32, actual_len]
  end

  # Fetches multiple byte ranges (`{offset, length}` pairs) from *path*,
  # coalescing overlapping or nearby ranges separated by at most *coalesce_gap*
  # bytes (default `DEFAULT_COALESCE_GAP`, 64 KiB) into fewer `#get_range`
  # calls.
  #
  # Returned slices match the exact order and length of *ranges*. Raises
  # `NotFoundError` if *path* does not exist.
  #
  # ```
  # store = ObjectStore::MemoryObjectStore.new
  # store.put("data.bin", "0123456789abcdef".to_slice)
  #
  # slices = store.get_ranges("data.bin", [{0_i64, 4_i64}, {10_i64, 6_i64}])
  # slices.map { |s| String.new(s) } # => ["0123", "abcdef"]
  # ```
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

  # Returns the byte length of the object at *path*, raising `NotFoundError` if
  # absent.
  def head_size(path : String) : Int64
    get(path).size.to_i64
  end

  # Returns metadata (`ObjectMeta`) for the object at *path*, raising
  # `NotFoundError` if absent.
  def head(path : String) : ObjectMeta
    ObjectMeta.new(path: path, size: head_size(path))
  end

  # Performs a conditional write using *mode* (`PutMode::Overwrite`,
  # `PutMode::Create`, or `PutMode.update(e_tag)`) and returns the resulting
  # `ObjectMeta`.
  #
  # Raises `PreconditionFailedError` if `PutMode::Create` collides with an
  # existing object or if `PutMode.update` fails because the object is missing
  # or its ETag does not match.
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

  # Performs a conditional read of *path* honoring *options*.
  #
  # - Raises `NotFoundError` if the object does not exist.
  # - Raises `PreconditionFailedError` if `options.if_match` does not match.
  # - Raises `NotModifiedError` if `options.if_none_match` matches.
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

  # Copies an object from *from* to *to*, overwriting *to* if it already exists.
  #
  # Raises `NotFoundError` if *from* does not exist.
  def copy(from : String, to : String) : Nil
    data = get(from)
    put(to, data)
  end

  # Copies an object from *from* to *to*, raising `PreconditionFailedError` if
  # *to* already exists or `NotFoundError` if *from* does not exist.
  def copy_if_not_exists(from : String, to : String) : Nil
    data = get(from)
    unless put_if_absent(to, data)
      raise PreconditionFailedError.new("Destination already exists: #{to.inspect}")
    end
  end

  # Moves an object from *from* to *to*, overwriting *to* if it already exists.
  #
  # Raises `NotFoundError` if *from* does not exist.
  def rename(from : String, to : String) : Nil
    if from == to
      # Ensure source exists
      head_size(from)
      return
    end
    copy(from, to)
    delete(from)
  end

  # Lists direct child objects and `/`-delimited common prefixes immediately
  # under *prefix* (analogous to Rust's
  # `object_store::ObjectStore::list_with_delimiter`).
  #
  # ```
  # store = ObjectStore::MemoryObjectStore.new
  # store.put("logs/2026/a.log", "a".to_slice)
  # store.put("logs/readme.txt", "hi".to_slice)
  #
  # res = store.list_with_delimiter("logs/")
  # res.objects.map(&.path) # => ["logs/readme.txt"]
  # res.common_prefixes     # => ["logs/2026/"]
  # ```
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

  # Starts a streaming multipart upload for *path* and returns a
  # `MultipartUpload` handle.
  #
  # Call `MultipartUpload#put_part` one or more times, then
  # `MultipartUpload#complete` to publish the object (or `MultipartUpload#abort`
  # to discard it).
  def put_multipart(path : String) : MultipartUpload
    BufferedMultipartUpload.new(self, path)
  end

  # Block helper for `#put_multipart`: yields a `MultipartUpload`, automatically
  # calling `MultipartUpload#complete` on normal exit and
  # `MultipartUpload#abort` if the block raises.
  #
  # ```
  # store = ObjectStore::MemoryObjectStore.new
  # store.put_multipart("archive.bin") do |upload|
  #   upload.put_part("part-1-".to_slice)
  #   upload.put_part("part-2".to_slice)
  # end
  # String.new(store.get("archive.bin")) # => "part-1-part-2"
  # ```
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

  # Opens a seekable read-only `IO` for *path*, yields it to the block, and
  # ensures the `IO` is closed before returning.
  #
  # ```
  # store.open_read("data/file.bin") do |io|
  #   io.seek(-8, IO::Seek::End)
  #   footer = Bytes.new(8)
  #   io.read_fully(footer)
  # end
  # ```
  def open_read(path : String, &)
    io = open_read_io(path)
    begin
      yield io
    ensure
      io.close
    end
  end

  # Opens a seekable read-only `IO` for *path*.
  #
  # The caller owns the returned `IO` and must call `#close` when finished.
  # Remote and caching backends return a `RangeReadIO`, while `LocalObjectStore`
  # returns a `File` or `LocalObjectStore::MmapReadIO`.
  def open_read_io(path : String) : IO
    IO::Memory.new(get(path), writable: false)
  end

  # Opens a writable `IO` for *path*, yields it to the block, and commits the
  # written bytes on normal exit.
  #
  # ```
  # store.open_write("reports/summary.txt") do |io|
  #   io << "total: " << 42 << '\n'
  # end
  # ```
  def open_write(path : String, &) : Nil
    io = IO::Memory.new
    yield io
    put(path, io.to_slice)
  end
end
