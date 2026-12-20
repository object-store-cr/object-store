require "file_utils"
require "../src/object-store"

module ObjectStoreInteropValidator
  extend self

  private def fail!(msg : String) : NoReturn
    STDERR.puts "FAIL: #{msg}"
    exit 1
  end

  private def assert!(cond : Bool, msg : String) : Nil
    fail!(msg) unless cond
  end

  private def run_parallel(workers : Int32, name : String, &block : Int32 -> Nil) : Nil
    done = Channel(Exception?).new(workers)
    {% if flag?(:execution_context) %}
      ctx = Fiber::ExecutionContext::Parallel.new(name, maximum: 4)
    {% end %}

    workers.times do |w|
      work = -> do
        err : Exception? = nil
        begin
          block.call(w)
        rescue ex
          err = ex
        ensure
          done.send(err)
        end
      end
      {% if flag?(:execution_context) %}
        ctx.spawn { work.call }
      {% else %}
        spawn { work.call }
      {% end %}
    end

    first_err : Exception? = nil
    workers.times do
      if err = done.receive
        first_err ||= err
      end
    end
    raise first_err if first_err
  end

  private def make_tagged_payload(fill_byte : UInt8, length : Int32) : Bytes
    Bytes.new(length, fill_byte)
  end

  private def verify_uniform_bytes!(data : Bytes, expected_len : Int32, allowed_a : UInt8, allowed_b : UInt8, context : String) : Nil
    assert!(data.size == expected_len, "#{context}: torn length #{data.size} != #{expected_len}")
    return if expected_len == 0
    first = data[0]
    assert!(
      first == allowed_a || first == allowed_b,
      "#{context}: unexpected leading byte 0x#{first.to_s(16)}"
    )
    i = 1
    while i < data.size
      if data[i] != first
        fail!("#{context}: torn read at offset #{i}: expected 0x#{first.to_s(16)}, got 0x#{data[i].to_s(16)}")
      end
      i += 1
    end
  end

  # Self-describing framed payload for randomized multi-fiber stress:
  # [4B magic "OSOK"][4B payload_len][4B repeat_byte as u32][payload_len bytes of repeat_byte][4B trailer "DONE"]
  private def make_framed_payload(tag_byte : UInt8, body_len : Int32) : Bytes
    total = 16 + body_len
    buf = Bytes.new(total)
    "OSOK".to_slice.copy_to(buf[0, 4])
    IO::ByteFormat::LittleEndian.encode(body_len.to_u32, buf[4, 4])
    IO::ByteFormat::LittleEndian.encode(tag_byte.to_u32, buf[8, 4])
    body_len.times { |i| buf[12 + i] = tag_byte }
    "DONE".to_slice.copy_to(buf[12 + body_len, 4])
    buf
  end

  private def verify_framed_payload!(data : Bytes, context : String) : Nil
    assert!(data.size >= 16, "#{context}: truncated payload size=#{data.size}")
    assert!(data[0, 4] == "OSOK".to_slice, "#{context}: bad header magic")
    body_len = IO::ByteFormat::LittleEndian.decode(UInt32, data[4, 4]).to_i32
    tag_byte = IO::ByteFormat::LittleEndian.decode(UInt32, data[8, 4]).to_u8
    assert!(data.size == 16 + body_len, "#{context}: length mismatch got #{data.size}, header claims #{16 + body_len}")
    assert!(data[12 + body_len, 4] == "DONE".to_slice, "#{context}: bad trailer magic")
    body_len.times do |i|
      if data[12 + i] != tag_byte
        fail!("#{context}: corrupted body byte at #{i}: expected 0x#{tag_byte.to_s(16)}, got 0x#{data[12 + i].to_s(16)}")
      end
    end
  end

  # 1. Strict PutMode::Create mutual exclusion across 30 fresh keys with 16 racing fibers.
  def test_put_mode_create_mutex(store : ObjectStore, label : String) : Nil
    keys = 30
    workers = 16

    keys.times do |k|
      path = "cas_create/#{label}/key_#{k}.bin"
      winners = Atomic(Int32).new(0)
      conflicts = Atomic(Int32).new(0)
      winner_id = Atomic(Int32).new(-1)

      run_parallel(workers, "create-race-#{label}") do |w|
        payload = "winner-#{w}-key-#{k}".to_slice
        begin
          meta = store.put_opts(path, payload, ObjectStore::PutMode::Create)
          assert!(meta.size == payload.size.to_i64, "#{label}: meta.size mismatch on Create")
          winners.add(1)
          winner_id.set(w)
        rescue ObjectStore::PreconditionFailedError
          conflicts.add(1)
        end
      end

      assert!(winners.get == 1, "#{label}: PutMode::Create key=#{k} had #{winners.get} winners (expected 1)")
      assert!(conflicts.get == workers - 1, "#{label}: PutMode::Create key=#{k} had #{conflicts.get} conflicts (expected #{workers - 1})")
      actual = String.new(store.get(path))
      expected = "winner-#{winner_id.get}-key-#{k}"
      assert!(actual == expected, "#{label}: PutMode::Create key=#{k} stored #{actual.inspect}, expected #{expected.inspect}")
    end

    puts "  [PASS] #{label}: strict PutMode::Create mutex (#{keys} keys x #{workers} fibers)"
  end

  # 2. Strict PutMode::Update CAS across 25 generations with 16 racing fibers.
  def test_put_mode_update_cas(store : ObjectStore, label : String) : Nil
    generations = 25
    workers = 16
    path = "cas_update/#{label}/counter.bin"

    meta = store.put_opts(path, "gen-0-init".to_slice, ObjectStore::PutMode::Create)
    current_etag = meta.e_tag || fail!("#{label}: head/put_opts returned nil e_tag")

    generations.times do |gen|
      winners = Atomic(Int32).new(0)
      conflicts = Atomic(Int32).new(0)
      next_etag_box = Channel(String).new(1)
      winner_payload_box = Channel(String).new(1)

      run_parallel(workers, "update-cas-#{label}") do |w|
        payload_str = "gen-#{gen + 1}-worker-#{w}"
        begin
          new_meta = store.put_opts(path, payload_str.to_slice, ObjectStore::PutMode.update(current_etag))
          winners.add(1)
          et = new_meta.e_tag || fail!("#{label}: Update returned nil e_tag")
          next_etag_box.send(et)
          winner_payload_box.send(payload_str)
        rescue ObjectStore::PreconditionFailedError
          conflicts.add(1)
        end
      end

      assert!(winners.get == 1, "#{label}: PutMode::Update gen=#{gen} had #{winners.get} winners (expected 1)")
      assert!(conflicts.get == workers - 1, "#{label}: PutMode::Update gen=#{gen} had #{conflicts.get} conflicts (expected #{workers - 1})")

      new_etag = next_etag_box.receive
      winner_payload = winner_payload_box.receive
      assert!(new_etag != current_etag, "#{label}: ETag did not advance at gen=#{gen}: #{new_etag.inspect}")
      actual = String.new(store.get(path))
      assert!(actual == winner_payload, "#{label}: stored payload #{actual.inspect} != winner #{winner_payload.inspect}")

      # Verify stale ETag is strictly rejected
      rejected = false
      begin
        store.put_opts(path, "stale-write".to_slice, ObjectStore::PutMode.update(current_etag))
      rescue ObjectStore::PreconditionFailedError
        rejected = true
      end
      assert!(rejected, "#{label}: stale ETag was not rejected at gen=#{gen}")
      current_etag = new_etag
    end

    puts "  [PASS] #{label}: strict PutMode::Update CAS (#{generations} generations x #{workers} fibers)"
  end

  # 3. Atomic rename / zero torn reads in buffered and mmap modes.
  def test_atomic_rename_zero_torn_reads(store : ObjectStore::LocalObjectStore, label : String) : Nil
    path = "torn/#{label}/shared_64k.bin"
    size = 64 * 1024
    byte_a = 'A'.ord.to_u8
    byte_b = 'B'.ord.to_u8
    buf_a = make_tagged_payload(byte_a, size)
    buf_b = make_tagged_payload(byte_b, size)

    store.put(path, buf_a)

    stop = Atomic(Bool).new(false)
    writes_done = Atomic(Int64).new(0_i64)
    reads_done = Atomic(Int64).new(0_i64)
    range_reads_done = Atomic(Int64).new(0_i64)

    writer_count = 4
    reader_count = 12
    total_workers = writer_count + reader_count
    writes_per_writer = 40

    run_parallel(total_workers, "torn-read-#{label}") do |w|
      if w < writer_count
        writes_per_writer.times do |i|
          payload = ((w + i) % 2 == 0) ? buf_a : buf_b
          store.put(path, payload)
          writes_done.add(1_i64)
          Fiber.yield if (i & 3) == 0
        end
        if writes_done.get >= (writer_count * writes_per_writer).to_i64
          stop.set(true)
        end
      else
        rng = Random::PCG32.new(9001_u64 + w.to_u64)
        iter = 0
        while !stop.get || iter < 30
          full = store.get(path)
          verify_uniform_bytes!(full, size, byte_a, byte_b, "#{label} get() worker=#{w} iter=#{iter}")
          reads_done.add(1_i64)

          off = rng.rand(size - 4096).to_i64
          len = (1 + rng.rand(4096)).to_i64
          slice = store.get_range(path, off, len)
          verify_uniform_bytes!(slice, len.to_i32, byte_a, byte_b, "#{label} get_range(#{off},#{len}) worker=#{w} iter=#{iter}")
          range_reads_done.add(1_i64)

          if store.use_mmap? && (iter & 3) == 0
            store.with_mapped_slice(path) do |mapped|
              verify_uniform_bytes!(mapped, size, byte_a, byte_b, "#{label} with_mapped_slice worker=#{w} iter=#{iter}")
            end
            store.with_mapped_range(path, off, len) do |mapped_r|
              verify_uniform_bytes!(mapped_r, len.to_i32, byte_a, byte_b, "#{label} with_mapped_range worker=#{w} iter=#{iter}")
            end
          end

          iter += 1
          Fiber.yield if (iter & 7) == 0
        end
      end
    end

    puts "  [PASS] #{label}: zero torn reads (#{writes_done.get} atomic puts, #{reads_done.get} full gets, #{range_reads_done.get} range gets)"
  end

  # 4. mmap invalidation on overwrite (larger, same-size, smaller than min_mmap_size) and delete.
  def test_mmap_invalidation(root : String) : Nil
    store = ObjectStore::LocalObjectStore.new(
      root,
      durable: false,
      use_mmap: true,
      max_mmap_entries: 16,
      min_mmap_size: 4096_i64,
    )
    begin
      path = "mmap_inv/doc.bin"
      v1 = Bytes.new(16 * 1024) { |i| ((i * 3 + 1) & 0xFF).to_u8 }
      v2_same = Bytes.new(16 * 1024) { |i| ((i * 7 + 5) & 0xFF).to_u8 }
      v3_larger = Bytes.new(32 * 1024) { |i| ((i * 11 + 9) & 0xFF).to_u8 }
      v4_small = Bytes.new(512) { |i| ((i * 13 + 2) & 0xFF).to_u8 }
      v5_large = Bytes.new(20 * 1024) { |i| ((i * 17 + 4) & 0xFF).to_u8 }

      # Initial write + two reads to confirm mmap cache miss then hit
      store.put(path, v1)
      assert!(store.get(path) == v1, "mmap v1 get mismatch")
      assert!(store.mmap_miss_count >= 1_i64, "expected mmap miss on first read")
      hits_before = store.mmap_hit_count
      assert!(store.get_range(path, 100_i64, 4096_i64) == v1[100, 4096], "mmap v1 range mismatch")
      assert!(store.mmap_hit_count > hits_before, "expected mmap hit on second read")

      # Hold an active mapped IO while overwriting: old mapping must stay safe & intact,
      # while new reads MUST see v2 immediately!
      old_io = store.open_read_io(path)
      begin
        store.put(path, v2_same)
        assert!(store.get(path) == v2_same, "mmap overwrite same-size served stale pages!")
        assert!(store.get_range(path, 4096_i64, 4096_i64) == v2_same[4096, 4096], "mmap overwrite same-size range stale!")
        store.with_mapped_slice(path) do |sl|
          assert!(sl == v2_same, "with_mapped_slice served stale pages after same-size overwrite!")
        end

        # Verify old_io still reads intact v1 bytes safely without SIGBUS/SIGSEGV
        old_buf = Bytes.new(v1.size)
        old_io.read_fully(old_buf)
        assert!(old_buf == v1, "retained MmapReadIO was corrupted by atomic overwrite!")
      ensure
        old_io.close
      end

      # Overwrite with larger size
      store.put(path, v3_larger)
      assert!(store.head_size(path) == v3_larger.size.to_i64, "mmap larger size head mismatch")
      assert!(store.get(path) == v3_larger, "mmap larger overwrite mismatch")
      assert!(store.get_range(path, 20_000_i64, 8_000_i64) == v3_larger[20_000, 8_000], "mmap larger range mismatch")

      # Overwrite with smaller-than-min_mmap_size payload (must invalidate mmap and fall back cleanly)
      store.put(path, v4_small)
      assert!(store.get(path) == v4_small, "mmap shrink below min_mmap_size served stale pages!")
      assert!(store.get_range(path, 10_i64, 200_i64) == v4_small[10, 200], "mmap shrink range mismatch")

      # Overwrite back to large, cache it, then delete -> all reads must raise NotFoundError
      store.put(path, v5_large)
      assert!(store.get(path) == v5_large, "mmap regrow mismatch")
      store.delete(path)
      assert!(!store.exists?(path), "exists? should be false after delete")

      not_found_count = 0
      begin
        store.get(path)
      rescue ObjectStore::NotFoundError
        not_found_count += 1
      end
      begin
        store.get_range(path, 0_i64, 100_i64)
      rescue ObjectStore::NotFoundError
        not_found_count += 1
      end
      begin
        store.head(path)
      rescue ObjectStore::NotFoundError
        not_found_count += 1
      end
      begin
        io = store.open_read_io(path)
        io.close
      rescue ObjectStore::NotFoundError
        not_found_count += 1
      end
      assert!(not_found_count == 4, "expected 4 NotFoundError after delete, got #{not_found_count}")

      puts "  [PASS] LocalObjectStore(use_mmap: true): mmap invalidation on overwrite (same/larger/smaller) & delete (hits=#{store.mmap_hit_count}, misses=#{store.mmap_miss_count})"
    ensure
      store.close
    end
  end

  # 5. 16-fiber randomized concurrent stress over a shared keyspace.
  def test_randomized_concurrent_stress(store : ObjectStore, label : String, root_to_check : String?) : Nil
    workers = 16
    ops_per_worker = 80
    key_space = Array(String).new(12) { |i| "stress/#{label}/k_#{i}.bin" }
    ops_completed = Atomic(Int64).new(0_i64)

    run_parallel(workers, "rand-stress-#{label}") do |w|
      rng = Random::PCG32.new(42_000_u64 + w.to_u64 * 131_u64)
      ops_per_worker.times do |step|
        key = key_space[rng.rand(key_space.size)]
        roll = rng.rand(100)

        if roll < 22
          # put
          tag = ((w * 7 + step) & 0xFF).to_u8
          body_len = 64 + rng.rand(8192)
          store.put(key, make_framed_payload(tag, body_len))
        elsif roll < 34
          # put_opts Create
          tag = ((w * 11 + step) & 0xFF).to_u8
          body_len = 64 + rng.rand(4096)
          begin
            store.put_opts(key, make_framed_payload(tag, body_len), ObjectStore::PutMode::Create)
          rescue ObjectStore::PreconditionFailedError | ObjectStore::NotFoundError
          end
        elsif roll < 46
          # put_opts Update (read current ETag then CAS)
          begin
            meta = store.head(key)
            if etag = meta.e_tag
              tag = ((w * 13 + step) & 0xFF).to_u8
              body_len = 64 + rng.rand(4096)
              store.put_opts(key, make_framed_payload(tag, body_len), ObjectStore::PutMode.update(etag))
            end
          rescue ObjectStore::NotFoundError | ObjectStore::PreconditionFailedError
          end
        elsif roll < 62
          # get + verify intact framed payload
          begin
            data = store.get(key)
            verify_framed_payload!(data, "#{label} stress get(#{key})")
          rescue ObjectStore::NotFoundError
          end
        elsif roll < 74
          # get_range (header 16 bytes or prefix)
          begin
            hdr = store.get_range(key, 0_i64, 12_i64)
            assert!(hdr.size == 12 && hdr[0, 4] == "OSOK".to_slice, "#{label} stress get_range corrupt header for #{key}")
          rescue ObjectStore::NotFoundError
          end
        elsif roll < 82
          # head
          begin
            meta = store.head(key)
            assert!(meta.size >= 16_i64, "#{label} stress head size=#{meta.size} < 16")
          rescue ObjectStore::NotFoundError
          end
        elsif roll < 89
          # copy
          dst = key_space[rng.rand(key_space.size)]
          if dst != key
            begin
              store.copy(key, dst)
            rescue ObjectStore::NotFoundError
            end
          end
        elsif roll < 95
          # delete
          store.delete(key)
        else
          # list
          listed = store.list("stress/#{label}/")
          listed.each do |p|
            assert!(!p.includes?(".tmp."), "#{label} list leaked temp file: #{p}")
            assert!(p.starts_with?("stress/#{label}/"), "#{label} list returned out-of-prefix key: #{p}")
          end
        end

        ops_completed.add(1_i64)
      end
    end

    # Post-stress integrity check: every remaining key must be valid framed payload and no .tmp.* files
    remaining = store.list("stress/#{label}/")
    remaining.each do |k|
      verify_framed_payload!(store.get(k), "#{label} post-stress get(#{k})")
    end
    if dir = root_to_check
      leftover_tmp = Dir.glob(File.join(dir, "**", "*")).select(&.includes?(".tmp."))
      assert!(leftover_tmp.empty?, "#{label}: leftover .tmp files: #{leftover_tmp}")
    end

    puts "  [PASS] #{label}: 16-fiber randomized stress (#{ops_completed.get} ops, #{remaining.size} surviving intact keys)"
  end

  # 6. CachingObjectStore coherence against a reference Hash(String, Bytes).
  def test_caching_store_coherence(root : String, disk_cache_dir : String) : Nil
    inner = ObjectStore::LocalObjectStore.new(root, durable: false, use_mmap: true, min_mmap_size: 1024_i64)
    cache = ObjectStore::CachingObjectStore.new(
      inner,
      block_size: 1024,
      max_memory_bytes: 8_i64 * 1024,
      max_object_cache_bytes: 4_i64 * 1024,
      disk_cache_dir: disk_cache_dir,
      max_disk_bytes: 24_i64 * 1024,
      copy_on_read: true,
    )

    begin
      ref = {} of String => Bytes
      rng = Random::PCG32.new(2026_1220_u64)
      keys = Array(String).new(16) { |i| "coh/bucket_#{i % 4}/obj_#{i}.bin" }

      250.times do |step|
        key = keys[rng.rand(keys.size)]
        roll = rng.rand(100)

        if roll < 28
          # put (varied sizes: 0B, small, multi-block, larger than max_object_cache_bytes)
          len = case rng.rand(5)
                when 0 then 0
                when 1 then 1 + rng.rand(512)
                when 2 then 1024 + rng.rand(3000)
                when 3 then 8192 + rng.rand(4096)
                else        2048
                end
          seed_b = (step & 0xFF).to_u8
          data = Bytes.new(len) { |j| ((j * 31 + seed_b.to_i32) & 0xFF).to_u8 }
          cache.put(key, data)
          ref[key] = data
        elsif roll < 38
          # open_write
          len = 128 + rng.rand(4096)
          seed_b = ((step * 5 + 3) & 0xFF).to_u8
          data = Bytes.new(len) { |j| ((j * 17 + seed_b.to_i32) & 0xFF).to_u8 }
          cache.open_write(key) { |io| io.write(data) }
          ref[key] = data
        elsif roll < 48
          # put_opts Create / Update
          data = Bytes.new(512 + rng.rand(2048)) { |j| ((j + step) & 0xFF).to_u8 }
          if ref.has_key?(key)
            # Create must fail; Update with current ETag must succeed
            failed_create = false
            begin
              cache.put_opts(key, data, ObjectStore::PutMode::Create)
            rescue ObjectStore::PreconditionFailedError
              failed_create = true
            end
            assert!(failed_create, "CachingObjectStore PutMode::Create did not fail on existing #{key}")

            et = cache.head(key).e_tag.not_nil!
            cache.put_opts(key, data, ObjectStore::PutMode.update(et))
            ref[key] = data
          else
            cache.put_opts(key, data, ObjectStore::PutMode::Create)
            ref[key] = data
          end
        elsif roll < 58
          # copy / rename
          dst = keys[rng.rand(keys.size)]
          if ref.has_key?(key) && dst != key
            if rng.rand(2) == 0
              cache.copy(key, dst)
              ref[dst] = ref[key].dup
            else
              cache.rename(key, dst)
              ref[dst] = ref.delete(key).not_nil!
            end
          end
        elsif roll < 70
          # delete
          cache.delete(key)
          ref.delete(key)
        elsif roll < 82
          # get & get_if_exists
          if expected = ref[key]?
            got = cache.get(key)
            assert!(got == expected, "CachingObjectStore get(#{key}) mismatch at step #{step}")
            # Mutate returned buffer (when writable) to verify copy_on_read protects cached bytes
            got[0] ^= 0xFF_u8 unless got.empty? || got.read_only?
            got2 = cache.get_if_exists(key)
            assert!(got2 == expected, "CachingObjectStore get_if_exists(#{key}) mismatch after caller mutation at step #{step}")
            if g2 = got2
              g2[0] ^= 0xAA_u8 unless g2.empty? || g2.read_only?
              assert!(cache.get(key) == expected, "CachingObjectStore get(#{key}) mutated cached entry at step #{step}")
            end
          else
            assert!(cache.get_if_exists(key).nil?, "CachingObjectStore returned stale object for deleted #{key}")
            raised = false
            begin
              cache.get(key)
            rescue ObjectStore::NotFoundError
              raised = true
            end
            assert!(raised, "CachingObjectStore get(#{key}) did not raise NotFoundError")
          end
        elsif roll < 94
          # get_range & head / head_size
          if expected = ref[key]?
            assert!(cache.head_size(key) == expected.size.to_i64, "CachingObjectStore head_size mismatch for #{key}")
            assert!(cache.head(key).size == expected.size.to_i64, "CachingObjectStore head.size mismatch for #{key}")
            if expected.size > 0
              off = rng.rand(expected.size).to_i64
              len = (1 + rng.rand(Math.min(expected.size, 3000))).to_i64
              avail = expected.size.to_i64 - off
              take = Math.min(len, avail).to_i32
              got_r = cache.get_range(key, off, len)
              assert!(got_r == expected[off.to_i32, take], "CachingObjectStore get_range(#{key}, #{off}, #{len}) mismatch at step #{step}")
            else
              assert!(cache.get_range(key, 0_i64, 16_i64).empty?, "CachingObjectStore empty object range non-empty")
            end
          end
        else
          # list comparison
          actual_list = cache.list("coh/")
          expected_list = ref.keys.sort!
          assert!(actual_list == expected_list, "CachingObjectStore list mismatch: got #{actual_list}, expected #{expected_list}")
        end

        assert!(cache.memory_used_bytes >= 0_i64 && cache.memory_used_bytes <= 8_i64 * 1024, "RAM cache budget exceeded: #{cache.memory_used_bytes}")
        assert!(cache.disk_used_bytes >= 0_i64 && cache.disk_used_bytes <= 24_i64 * 1024, "Disk cache budget exceeded: #{cache.disk_used_bytes}")
      end

      # Final full sweep verification against reference Hash
      assert!(cache.list("coh/") == ref.keys.sort!, "Final CachingObjectStore key set mismatch")
      ref.each do |k, expected|
        assert!(cache.get(k) == expected, "Final get mismatch for #{k}")
        assert!(cache.head_size(k) == expected.size.to_i64, "Final head_size mismatch for #{k}")
        if expected.size > 16
          assert!(cache.get_range(k, 7_i64, expected.size.to_i64) == expected[7..], "Final get_range mismatch for #{k}")
        end
      end

      puts "  [PASS] CachingObjectStore coherence (250 randomized ops vs Hash oracle; hits=#{cache.cache_hits}, disk_hits=#{cache.disk_hits}, evictions=#{cache.evictions})"
    ensure
      cache.close
      inner.close
    end
  end

  def run_all : Nil
    mode = {% if flag?(:execution_context) %} "execution_context" {% else %} "standard" {% end %}
    puts "=== ObjectStore Interop & Linearizability Validation (#{mode}) ==="

    tmp_root = File.tempname("querious_object_store_interop")
    Dir.mkdir_p(tmp_root)
    begin
      buf_dir = File.join(tmp_root, "buffered")
      mmap_dir = File.join(tmp_root, "mmap")
      mmap_inv_dir = File.join(tmp_root, "mmap_inv")
      cache_backing_dir = File.join(tmp_root, "cache_backing")
      cache_disk_dir = File.join(tmp_root, "cache_disk")
      cache_stress_backing_dir = File.join(tmp_root, "cache_stress_backing")
      cache_stress_disk_dir = File.join(tmp_root, "cache_stress_disk")

      [buf_dir, mmap_dir, mmap_inv_dir, cache_backing_dir, cache_disk_dir, cache_stress_backing_dir, cache_stress_disk_dir].each do |d|
        Dir.mkdir_p(d)
      end

      # A. LocalObjectStore (buffered)
      buffered = ObjectStore::LocalObjectStore.new(buf_dir, durable: false, use_mmap: false)
      begin
        test_put_mode_create_mutex(buffered, "LocalObjectStore(buffered)")
        test_put_mode_update_cas(buffered, "LocalObjectStore(buffered)")
        test_atomic_rename_zero_torn_reads(buffered, "LocalObjectStore(buffered)")
        test_randomized_concurrent_stress(buffered, "LocalObjectStore(buffered)", buf_dir)
      ensure
        buffered.close
      end

      # B. LocalObjectStore (use_mmap: true)
      mmapped = ObjectStore::LocalObjectStore.new(mmap_dir, durable: false, use_mmap: true, max_mmap_entries: 32, min_mmap_size: 4096_i64)
      begin
        test_put_mode_create_mutex(mmapped, "LocalObjectStore(mmap)")
        test_put_mode_update_cas(mmapped, "LocalObjectStore(mmap)")
        test_atomic_rename_zero_torn_reads(mmapped, "LocalObjectStore(mmap)")
        test_randomized_concurrent_stress(mmapped, "LocalObjectStore(mmap)", mmap_dir)
      ensure
        mmapped.close
      end

      # C. Dedicated mmap invalidation tests
      test_mmap_invalidation(mmap_inv_dir)

      # D. CachingObjectStore (RAM + disk cache) coherence & concurrent CAS/stress
      test_caching_store_coherence(cache_backing_dir, cache_disk_dir)

      cache_backing = ObjectStore::LocalObjectStore.new(cache_stress_backing_dir, durable: false, use_mmap: true)
      cache_stress = ObjectStore::CachingObjectStore.new(
        cache_backing,
        block_size: 2048,
        max_memory_bytes: 128_i64 * 1024,
        max_object_cache_bytes: 16_i64 * 1024,
        disk_cache_dir: cache_stress_disk_dir,
        max_disk_bytes: 256_i64 * 1024,
      )
      begin
        test_put_mode_create_mutex(cache_stress, "CachingObjectStore")
        test_put_mode_update_cas(cache_stress, "CachingObjectStore")
        test_randomized_concurrent_stress(cache_stress, "CachingObjectStore", cache_stress_backing_dir)
      ensure
        cache_stress.close
        cache_backing.close
      end

      puts "=== ALL ObjectStore interop checks PASSED ==="
    ensure
      FileUtils.rm_rf(tmp_root)
    end
  end
end

ObjectStoreInteropValidator.run_all
