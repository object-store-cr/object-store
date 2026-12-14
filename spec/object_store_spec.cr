require "./spec_helper"
require "http/server"
require "file_utils"

describe "ObjectStore Range & Head Operations" do
  it "supports get_range and head_size on MemoryObjectStore and LocalObjectStore" do
    with_checked_pool do |_pool|
      payload = "0123456789ABCDEF".to_slice

      mem = Querious::IOStore::MemoryObjectStore.new
      mem.put("data.bin", payload)
      mem.head_size("data.bin").should eq(16_i64)
      String.new(mem.get_range("data.bin", 4_i64, 6_i64)).should eq("456789")
      String.new(mem.get_range("data.bin", 12_i64, 100_i64)).should eq("CDEF")
      mem.get_range("data.bin", 100_i64, 5_i64).should eq(Bytes.empty)
      mem.get_range("data.bin", 0_i64, 0_i64).should eq(Bytes.empty)

      tmp_dir = File.tempname("querious_local_store")
      Dir.mkdir_p(tmp_dir)
      begin
        local = Querious::IOStore::LocalObjectStore.new(tmp_dir)
        local.put("sub/data.bin", payload)
        local.head_size("sub/data.bin").should eq(16_i64)
        String.new(local.get_range("sub/data.bin", 2_i64, 5_i64)).should eq("23456")
        String.new(local.get_range("sub/data.bin", 14_i64, 10_i64)).should eq("EF")
        local.get_range("sub/data.bin", 50_i64, 5_i64).should eq(Bytes.empty)
      ensure
        FileUtils.rm_rf(tmp_dir)
      end
    end
  end
end

describe Querious::IOStore::HttpObjectStore do
  it "performs put, get, get_range (206 & 200 fallback), head_size, exists?, list, and delete over HTTP" do
    with_checked_pool do |_pool|
      objects = {} of String => Bytes
      observed_ranges = [] of String
      observed_auth = [] of String

      server = HTTP::Server.new do |ctx|
        if tok = ctx.request.headers["X-Custom-Token"]?
          observed_auth << tok
        end
        key = ctx.request.path.lstrip('/')

        case ctx.request.method
        when "PUT"
          body = ctx.request.body.try(&.getb_to_end) || Bytes.empty
          objects[key] = body
          ctx.response.status_code = 200
        when "HEAD"
          if data = objects[key]?
            ctx.response.headers["Content-Length"] = data.size.to_s
            ctx.response.status_code = 200
          else
            ctx.response.status_code = 404
          end
        when "GET"
          if key.empty?
            ctx.response.headers["Content-Type"] = "application/json"
            ctx.response.print(objects.keys.sort!.to_json)
          elsif data = objects[key]?
            if range = ctx.request.headers["Range"]?
              observed_ranges << range
              if key == "no-range.bin"
                # Simulate a server ignoring Range header and returning 200 OK
                ctx.response.status_code = 200
                ctx.response.write(data)
              elsif range =~ /\Abytes=(\d+)-(\d+)\z/
                s = $1.to_i
                e = Math.min($2.to_i, data.size - 1)
                if s >= data.size
                  ctx.response.status_code = 416
                else
                  ctx.response.status_code = 206
                  ctx.response.headers["Content-Range"] = "bytes #{s}-#{e}/#{data.size}"
                  ctx.response.write(data[s..e])
                end
              end
            else
              ctx.response.status_code = 200
              ctx.response.write(data)
            end
          else
            ctx.response.status_code = 404
          end
        when "DELETE"
          objects.delete(key)
          ctx.response.status_code = 204
        else
          ctx.response.status_code = 405
        end
      end

      addr = server.bind_tcp("127.0.0.1", 0)
      done = Channel(Nil).new(1)
      spawn do
        begin
          server.listen
        rescue IO::Error
        ensure
          done.send(nil)
        end
      end

      begin
        store = Querious::IOStore::HttpObjectStore.new(
          "http://127.0.0.1:#{addr.port}",
          HTTP::Headers{"X-Custom-Token" => "tok-42"},
        )

        store.exists?("hello.txt").should be_false
        store.put("hello.txt", "Hello, Querious HTTP!".to_slice)
        store.exists?("hello.txt").should be_true
        store.head_size("hello.txt").should eq(21_i64)
        String.new(store.get("hello.txt")).should eq("Hello, Querious HTTP!")

        # Range read with 206 Partial Content
        partial = store.get_range("hello.txt", 7_i64, 8_i64)
        String.new(partial).should eq("Querious")
        observed_ranges.should contain("bytes=7-14")

        # Range read with 200 OK fallback slicing
        store.put("no-range.bin", "ABCDEFGHIJ".to_slice)
        fallback = store.get_range("no-range.bin", 3_i64, 4_i64)
        String.new(fallback).should eq("DEFG")

        # Listing and deletion
        store.list.should eq(["hello.txt", "no-range.bin"])
        store.list("hello").should eq(["hello.txt"])
        store.delete("hello.txt")
        store.exists?("hello.txt").should be_false

        observed_auth.should_not be_empty
        observed_auth.all? { |t| t == "tok-42" }.should be_true
      ensure
        server.close
        done.receive
      end
    end
  end
end
