# Precompile workload: run the real client code paths so the first send, receive,
# upload or download in user code does not pay for JIT compilation.
#
# The messaging clients talk to the in-process loopback AMQP peer over a TCP
# socket on 127.0.0.1 (the in-memory transport is the fallback where sockets are
# unavailable), and the Blob client to a minimal in-process HTTP server on
# 127.0.0.1, so the socket and HTTP code that real connections use is compiled
# too. Nothing leaves the machine.

using PrecompileTools: @setup_workload, @compile_workload
import Dates
import HTTP
import Reseau
import URIs

# --- AMQP over loopback TCP ---------------------------------------------------------

function _precompile_amqp_listener()
    listener = Reseau.TCP.listen("127.0.0.1:0"; backlog = 16)
    port = Reseau.TCP.addr(listener).port
    task = Threads.@spawn while true
        conn = try
            Reseau.TCP.accept(listener)
        catch
            break
        end
        Threads.@spawn AMQP.serve_loopback(AMQP.SocketTransport(conn, "precompile-peer"))
    end
    return listener, port, task
end

function _precompile_messaging(sb_client, eh_producer, eh_consumer)
    sb_client() do client
        sender = ServiceBus.get_queue_sender(client, "q")
        ServiceBus.send_messages(sender, ServiceBus.ServiceBusMessage("one"; application_properties = Dict("n" => 1)))
        ServiceBus.send_messages(sender, [ServiceBus.ServiceBusMessage("two"), ServiceBus.ServiceBusMessage("three")])
        receiver = ServiceBus.get_queue_receiver(client, "q"; max_wait_time = 1)
        msgs = ServiceBus.receive_messages(receiver; max_message_count = 3, max_wait_time = 1)
        for msg in msgs
            ServiceBus.body_as_str(msg)
            msg.sequence_number
            ServiceBus.complete_message(receiver, msg)
        end
    end
    eh_producer() do producer
        batch = EventHubs.create_batch(producer; partition_id = "0")
        EventHubs.add!(batch, EventHubs.EventData("event"; properties = Dict("i" => 1)))
        EventHubs.send_batch(producer, batch)
        EventHubs.get_eventhub_properties(producer)
    end
    consumer = eh_consumer()
    task = Threads.@spawn EventHubs.receive(
        consumer, (ctx, ev) -> close(consumer);
        partition_id = "0", starting_position = "-1", max_wait_time = 0.2
    )
    timedwait(() -> istaskdone(task), 10.0)
    close(consumer)
    timedwait(() -> istaskdone(task), 5.0)
    return nothing
end

# --- Blob Storage against a minimal in-process server ---------------------------------

function _precompile_blob_handler(store::Dict{String, Vector{UInt8}}, lk::ReentrantLock)
    return function (req::HTTP.Request)
        u = URIs.URI(req.target)
        path = URIs.unescapeuri(u.path)
        q = URIs.queryparams(u)
        comp, restype = get(q, "comp", ""), get(q, "restype", "")
        body = req.body isa HTTP.EmptyBody ? UInt8[] : Vector{UInt8}(copy(req.body))
        hdrs = ["ETag" => "\"0x1\"", "Last-Modified" => "Mon, 05 Jan 2026 10:11:12 GMT", "x-ms-request-id" => "1"]
        if req.method == "PUT"
            restype == "container" && return HTTP.Response(201, hdrs)
            if comp == "block"
                @lock lk store[path * "#" * q["blockid"]] = body
            elseif comp == "blocklist"
                ids = [m.captures[1] for m in eachmatch(r"<Latest>([^<]*)</Latest>", String(body))]
                @lock lk store[path] = reduce(vcat, (store[path * "#" * id] for id in ids); init = UInt8[])
            else
                @lock lk store[path] = body
            end
            return HTTP.Response(201, hdrs)
        elseif req.method == "DELETE"
            return HTTP.Response(202, hdrs)
        elseif req.method == "GET" && comp == "list"
            names = @lock lk sort!([k for k in keys(store) if !occursin('#', k)])
            items = join(
                "<Blob><Name>$(basename(n))</Name><Properties><Last-Modified>Mon, 05 Jan 2026 10:11:12 GMT</Last-Modified>" *
                    "<Etag>0x1</Etag><Content-Length>$(length(store[n]))</Content-Length><Content-MD5>AAAAAAAAAAAAAAAAAAAAAA==</Content-MD5>" *
                    "<BlobType>BlockBlob</BlobType></Properties></Blob>" for n in names
            )
            return HTTP.Response(
                200, ["Content-Type" => "application/xml"],
                "<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults><Blobs>$(items)</Blobs><NextMarker/></EnumerationResults>"
            )
        end
        data = @lock lk get(store, path, nothing)
        data === nothing && return HTTP.Response(404, ["x-ms-error-code" => "BlobNotFound"])
        push!(hdrs, "x-ms-blob-type" => "BlockBlob", "Content-Type" => "application/octet-stream")
        req.method == "HEAD" && return HTTP.Response(200, push!(hdrs, "Content-Length" => string(length(data))))
        m = match(r"bytes=(\d+)-(\d+)", HTTP.header(req, "x-ms-range", ""))
        m === nothing && return HTTP.Response(200, hdrs, data)
        a = parse(Int, m.captures[1])
        b = min(parse(Int, m.captures[2]), length(data) - 1)
        a >= length(data) && return HTTP.Response(416, hdrs)
        push!(hdrs, "Content-Range" => "bytes $a-$b/$(length(data))")
        return HTTP.Response(206, hdrs, data[(a + 1):(b + 1)])
    end
end

function _precompile_blob(port::Int)
    B = Storage.Blob
    cs = "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=$(Storage.DEV_ACCOUNT_KEY);" *
        "BlobEndpoint=http://127.0.0.1:$(port)/devstoreaccount1;"
    svc = B.from_connection_string(
        B.BlobServiceClient, cs; max_single_put_size = 1024, max_block_size = 512,
        max_single_get_size = 1024, max_chunk_get_size = 512, retry_total = 0
    )
    c = B.create_container(svc, "precompile")
    data = rand(UInt8, 3000)
    B.upload_blob(c, "small.txt", "hello"; overwrite = true)
    B.upload_blob(c, "big.bin", data; overwrite = true, max_concurrency = 2)          # staged blocks
    B.upload_blob(c, "io.bin", IOBuffer(data); overwrite = true)                    # unknown length
    B.content_as_text(B.download_blob(c, "small.txt"))
    B.readall(B.download_blob(c, "big.bin"; max_concurrency = 2))                   # ranged, parallel
    B.readall(B.download_blob(c, "big.bin"))
    B.readinto(B.download_blob(c, "big.bin"; max_concurrency = 2), IOBuffer())
    foreach(identity, B.chunks(B.download_blob(c, "big.bin")))
    read(B.download_blob(c, "big.bin"), String)
    bc = B.get_blob_client(c, "big.bin")
    B.get_blob_properties(bc)
    B.exists(bc)
    collect(B.list_blobs(c))
    B.delete_blob(c, "small.txt")
    B.delete_container(svc, "precompile")
    return nothing
end

# Methods reached at run time only through TLS connections (no TLS peer is run here).
for T in (AMQP.SocketTransport{Reseau.TLS.Conn},)
    precompile(AMQP.read_some!, (T, Vector{UInt8}))
    precompile(AMQP.read_some!, (T, Base.FastContiguousSubArray{UInt8, 1, Vector{UInt8}, Tuple{UnitRange{Int}}}))
    precompile(AMQP.write_all, (T, Vector{UInt8}))
    precompile(AMQP.write_all, (T, Base.FastContiguousSubArray{UInt8, 1, Vector{UInt8}, Tuple{UnitRange{Int}}}))
end

@setup_workload begin
    cred = AzureCore.AzureNamedKeyCredential("precompile", "key")
    @compile_workload begin
        try
            # codec
            m = AMQP.AMQPMessage(
                Vector{UInt8}("x"); application_properties = Dict{String, Any}("a" => 1),
                message_annotations = Dict{Any, Any}(:k => "v")
            )
            AMQP.decode_message(AMQP.encode_message(m))
            AzureCore.generate_sas_token("sb://precompile.localhost/q", "n", "k")
        catch err
            @debug "precompile workload (codec) failed" exception = err
        end

        # Service Bus and Event Hubs over loopback TCP; in memory if sockets are unavailable
        tcp = try
            _precompile_amqp_listener()
        catch err
            @debug "precompile workload: no loopback TCP listener" exception = err
            nothing
        end
        try
            if tcp !== nothing
                cs = "Endpoint=sb://127.0.0.1:$(tcp[2]);SharedAccessKeyName=n;SharedAccessKey=k;UseDevelopmentEmulator=true"
                _precompile_messaging(
                    f -> ServiceBus.from_connection_string(f, ServiceBus.ServiceBusClient, cs; auth_timeout = 10),
                    f -> EventHubs.from_connection_string(
                        f, EventHubs.EventHubProducerClient, cs; eventhub_name = "hub", auth_timeout = 10
                    ),
                    () -> EventHubs.from_connection_string(
                        EventHubs.EventHubConsumerClient, cs; eventhub_name = "hub", consumer_group = "\$Default",
                        auth_timeout = 10
                    )
                )
            else
                _precompile_messaging(
                    f -> ServiceBus.ServiceBusClient(f, "precompile.localhost", cred; _scheme = :loopback, auth_timeout = 10),
                    f -> EventHubs.EventHubProducerClient(
                        f, "precompile.localhost", "hub", cred; _scheme = :loopback, auth_timeout = 10
                    ),
                    () -> EventHubs.EventHubConsumerClient(
                        "precompile.localhost", "hub", "\$Default", cred; _scheme = :loopback, auth_timeout = 10
                    )
                )
            end
        catch err
            @debug "precompile workload (messaging) failed" exception = err
        finally
            if tcp !== nothing
                try
                    close(tcp[1])
                catch
                end
                timedwait(() -> istaskdone(tcp[3]), 5.0)
            end
        end

        # Blob Storage: real requests against an in-process server
        server = nothing
        try
            store = Dict{String, Vector{UInt8}}()
            server = HTTP.serve!(_precompile_blob_handler(store, ReentrantLock()), "127.0.0.1", 0; listenany = true)
            _precompile_blob(HTTP.port(server))
        catch err
            @debug "precompile workload (blob requests) failed" exception = err
        finally
            server === nothing || try
                HTTP.forceclose(server)
            catch
            end
        end
        try
            # Blob Storage: signing, SAS and response parsing without a server
            B = Storage.Blob
            svc = B.from_connection_string(B.BlobServiceClient, "UseDevelopmentStorage=true")
            bc = B.get_blob_client(B.get_container_client(svc, "c"), "dir/b.txt")
            bc.url
            key = Storage.DEV_ACCOUNT_KEY
            Storage.shared_key_signature(
                "devstoreaccount1", key, "GET", bc.url * "?comp=list",
                ["x-ms-date" => "Mon, 05 Jan 2026 10:11:12 GMT", "x-ms-version" => Storage.DEFAULT_API_VERSION]
            )
            B.generate_blob_sas("a", "c", "b"; account_key = key, permission = "r", expiry = Dates.DateTime(2030))
            B.generate_account_sas("a", key, "sco", "rl", Dates.DateTime(2030))
            xml = "﻿<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults><Blobs><Blob><Name>b</Name>" *
                "<Properties><Last-Modified>Mon, 05 Jan 2026 10:11:12 GMT</Last-Modified><Etag>0x1</Etag>" *
                "<Content-Length>1</Content-Length><BlobType>BlockBlob</BlobType></Properties><Metadata><k>v</k>" *
                "</Metadata></Blob><BlobPrefix><Name>d/</Name></BlobPrefix></Blobs><NextMarker/></EnumerationResults>"
            x = Storage.xml_parse(xml)
            [B._blob_properties_from_xml(e, "c") for e in Storage.xfindall(Storage.xfind(x, "Blobs"), "Blob")]
            resp = HTTP.Response(
                200, [
                    "ETag" => "\"0x1\"", "Content-Length" => "1", "x-ms-meta-k" => "v",
                    "Last-Modified" => "Mon, 05 Jan 2026 10:11:12 GMT", "x-ms-blob-type" => "BlockBlob",
                ]
            )
            B._blob_properties_from_headers(resp, bc)
            Storage.response_dict(resp)
            Storage.storage_error(HTTP.Response(404, ["x-ms-error-code" => "BlobNotFound"]))
        catch err
            @debug "precompile workload (storage) failed" exception = err
        end
    end
end
