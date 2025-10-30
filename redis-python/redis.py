from collections import deque
import socket  # noqa: F401
import threading  # noqa: F401
import time  # noqa: F401

def main():
    # You can use print statements as follows for debugging, they'll be visible when running tests.
    print("Logs from your program will appear here!")

    redis_data = {}
    redis_ttl = {}
    redis_conds = {}
    redis_any_cond = threading.Condition()
    server_socket = socket.create_server(("localhost", 6379), reuse_port=True)
    server_socket.listen()
    # Command registry and decorator -------------------------------------------------
    COMMANDS = {}

    def command(name: bytes):
        """Decorator to register a handler for a command name (bytes)."""
        def decorator(fn):
            COMMANDS[name.upper()] = fn
            return fn
        return decorator

    def parse_resp(raw: bytes) -> list:
        """Parse a minimal RESP array or inline command and return list of byte tokens.

        Supports the simple RESP Array format produced by redis-cli, e.g.:
        *3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n
        Falls back to splitting inline bytes on whitespace.
        """
        try:
            raw = raw.strip()
            if not raw:
                return []
            if raw.startswith(b"*"):
                # RESP Array
                parts = raw.split(b"\r\n")
                count = int(parts[0][1:])
                tokens = []
                idx = 1
                while len(tokens) < count and idx < len(parts):
                    if parts[idx].startswith(b"$"):
                        # next line is the payload (unless length is -1)
                        length = int(parts[idx][1:])
                        if length == -1:
                            tokens.append(b"")
                            idx += 1
                        else:
                            # payload is next line
                            if idx + 1 < len(parts):
                                tokens.append(parts[idx + 1])
                            else:
                                tokens.append(b"")
                            idx += 2
                    else:
                        # skip unexpected line
                        idx += 1
                return tokens
            else:
                # Inline command fallback
                return raw.split()
        except Exception:
            return []

    # Decorated handlers -------------------------------------------------------------
    @command(b"PING")
    def handle_ping(args, redis_data):
        return create_resp_simple_string("PONG")

    @command(b"ECHO")
    def handle_echo(args, redis_data):
        msg = args[0] if args else b""
        return create_resp_bulk_string(msg)

    @command(b"SET")
    def handle_set(args, redis_data):
        # args: key, value, [option, optval, ...]
        if len(args) < 2:
            return create_resp_simple_string("ERR")
        key, value = args[0], args[1]
        redis_data[key] = value
        # optional EX or PX handling
        if len(args) > 2:
            now = time.time()
            i = 2
            while i < len(args) - 1:
                opt = args[i].upper()
                if opt == b"PX":
                    expiry = now + int(args[i + 1]) / 1000
                    redis_ttl[key] = expiry
                elif opt == b"EX":
                    expiry = now + int(args[i + 1])
                    redis_ttl[key] = expiry
                i += 2
        return create_resp_simple_string("OK")

    @command(b"GET")
    def handle_get(args, redis_data):
        if not args:
            return create_resp_bulk_string(b"")
        key = args[0]
        if key in redis_ttl and time.time() > redis_ttl[key]:
            redis_data.pop(key, None)
            redis_ttl.pop(key, None)
        if key not in redis_data:
            return create_resp_bulk_string(b"")
        return create_resp_bulk_string(redis_data.get(key, b""))

    @command(b"RPUSH")
    def handle_rpush(args, redis_data):
        if not args:
            return create_resp_integer(0)
        key = args[0]
        values = args[1:]
        if key not in redis_data:
            redis_data[key] = []
        redis_data[key].extend(values)
        # notify any waiters on this key
        if key in redis_conds:
            cond = redis_conds[key]
            with cond:
                cond.notify_all()
        return create_resp_integer(len(redis_data[key]))

    @command(b"LPUSH")
    def handle_lpush(args, redis_data):
        if not args:
            return create_resp_integer(0)
        key = args[0]
        values = args[1:]
        if key not in redis_data:
            redis_data[key] = []
        # LPUSH pushes values to the head, left-most, preserving order
        redis_data[key] = list(reversed(values)) + redis_data[key]
        # notify any waiters on this key
        if key in redis_conds:
            cond = redis_conds[key]
            with cond:
                cond.notify_all()
        return create_resp_integer(len(redis_data[key]))

    @command(b"LRANGE")
    def handle_lrange(args, redis_data):
        if len(args) < 3:
            return b"*0\r\n"
        key = args[0]
        start = int(args[1])
        end = int(args[2])
        lst = redis_data.get(key, [])
        if not lst or start >= len(lst) or (end > 0 and start > end):
            return b"*0\r\n"
        if end == -1:
            end = len(lst) - 1
        else:
            end = min(end, len(lst) - 1)
        result = lst[start:end + 1]
        resp = b"*" + str(len(result)).encode() + b"\r\n"
        for item in result:
            resp += create_resp_bulk_string(item)
        return resp

    @command(b"LLEN")
    def handle_llen(args, redis_data):
        key = args[0] if args else b""
        length = len(redis_data.get(key, []))
        return create_resp_integer(length)

    @command(b"BLPOP")
    def handle_blpop(args, redis_data):
        # Event-driven BLPOP: support single key + optional timeout
        if not args:
            return create_resp_array([], -1)
        key = args[0]
        timeout = float(args[1]) if len(args) > 1 else 0
        # get or create a Condition for this key
        cond = redis_conds.setdefault(key, threading.Condition())
        end_time = time.time() + timeout if timeout > 0 else None
        with cond:
            while True:
                if key in redis_data and len(redis_data[key]) > 0:
                    value = redis_data[key].pop(0)
                    return create_resp_array([key, value], 2)
                # wait indefinitely if timeout == 0 (original behavior)
                if timeout == 0:
                    cond.wait()
                else:
                    remaining = end_time - time.time()
                    if remaining <= 0:
                        break
                    cond.wait(remaining)
        # timeout expired
        return create_resp_array([], -1)

    @command(b"LPOP")
    def handle_lpop(args, redis_data):
        if not args:
            return create_resp_bulk_string(b"")
        key = args[0]
        if key not in redis_data or len(redis_data[key]) == 0:
            return create_resp_bulk_string(b"")
        if len(args) > 1:
            count = int(args[1])
            count = min(count, len(redis_data[key]))
            values = [redis_data[key].pop(0) for _ in range(count)]
            return create_resp_array(values, count)
        value = redis_data[key].pop(0)
        return create_resp_bulk_string(value)

    @command(b"INCR")
    def handle_incr(args, redis_data):
        # INCR returns an integer reply
        key = args[0] if args else b""
        if key not in redis_data:
            redis_data[key] = b"0"
        val = redis_data[key]
        try:
            if isinstance(val, (bytes, bytearray)):
                num = int(val.decode())
            else:
                num = int(val)
        except Exception:
            return create_resp_simple_string("ERR value is not an integer or out of range", error=True)
        num += 1
        redis_data[key] = str(num).encode()
        return create_resp_integer(num)
    
    @command(b"DISCARD")
    def handle_discard(args, redis_data):
        return create_resp_simple_string("OK")
    
    @command(b"ZADD")
    def handle_zadd(args, redis_data):
        key = args[0]
        if key not in redis_data:
            redis_data[key] = {}
        zset = redis_data[key]
        added = 0
        for i in range(1, len(args), 2):
            try:
                score = float(args[i].decode())
            except ValueError:
                return create_resp_simple_string("ERR value is not a valid float", error=True)
            member = args[i + 1]
            if member not in zset:
                added += 1
            zset[member] = score
        return create_resp_integer(added)
    
    @command(b"ZRANK")
    def handle_zrank(args, redis_data):
        key = args[0]
        member = args[1]
        if key not in redis_data:
            return create_resp_bulk_string(b"")
        zset = redis_data[key]
        sorted_members = sorted(zset.items(), key=lambda x: (x[1], x[0]))
        for rank, (m, _) in enumerate(sorted_members):
            if m == member:
                return create_resp_integer(rank)
        return create_resp_bulk_string(b"")
    
    @command(b"ZRANGE")
    def handle_zrange(args, redis_data):
        key = args[0]
        start = int(args[1])
        end = int(args[2])
        if key not in redis_data:
            return create_resp_array([], 0)
        zset = redis_data[key]
        if start >= len(zset) or (end > 0 and start > end):
            return create_resp_array([], 0)
        sorted_members = sorted(zset.items(), key=lambda x: (x[1], x[0]))
        members = [m for m, _ in sorted_members]
        if end == -1 or end >= len(members):
            end = len(members) - 1
        else:
            end = min(end, len(members) - 1)
        result = members[start:end + 1]
        resp = b"*" + str(len(result)).encode() + b"\r\n"
        for item in result:
            resp += create_resp_bulk_string(item)
        return resp

    @command(b"ZCARD")
    def handle_zcard(args, redis_data):
        key = args[0] if args else b""
        if key not in redis_data:
            return create_resp_integer(0)
        zset = redis_data[key]
        return create_resp_integer(len(zset))
    
    @command(b"ZSCORE")
    def handle_zscore(args, redis_data):
        key = args[0]
        member = args[1]
        if key not in redis_data:
            return create_resp_bulk_string(b"")
        zset = redis_data[key]
        if member not in zset:
            return create_resp_bulk_string(b"")
        score = zset[member]
        return create_resp_bulk_string(str(score).encode())
    
    @command(b"ZREM")
    def handle_zrem(args, redis_data):
        key = args[0]
        member = args[1]
        if key not in redis_data:
            return create_resp_integer(0)
        zset = redis_data[key]
        removed = 0
        if member in zset:
            del zset[member]
            removed += 1
        return create_resp_integer(removed)

    @command(b"TYPE")
    def handle_type(args, redis_data):
        key = args[0] if args else b""
        if key not in redis_data:
            return create_resp_simple_string("none")
        val = redis_data[key]
        if isinstance(val, list) and len(val) > 0 and all(isinstance(item, dict) for item in val):
            return create_resp_simple_string("stream")
        elif isinstance(val, list):
            return create_resp_simple_string("list")
        elif isinstance(val, dict):
            return create_resp_simple_string("zset")
        else:
            return create_resp_simple_string("string")
    
    @command(b"XADD")
    def handle_xadd(args, redis_data):
        key = args[0]
        entry_id = args[1]
        if key not in redis_data:
            redis_data[key] = []
        stream = redis_data[key]
        if len(stream) > 0:
            last_id = stream[-1]["id"]
            if entry_id == b"*":
                last_ms, last_seq = map(int, last_id.split(b"-"))
                entry_id = last_ms + b"-" + str(last_seq + 1)
            elif b"-" in entry_id and b"*" in entry_id:
                if entry_id.split(b"-")[0] == last_id.split(b"-")[0]:
                    entry_id = entry_id.split(b'-')[0] + b"-" + bytes(str(int(last_id.split(b'-')[1]) + 1), 'utf-8')
                else:
                    entry_id = entry_id.split(b'-')[0] + b"-0"
            elif entry_id == b"0-0":
                return create_resp_simple_string("ERR The ID specified in XADD must be greater than 0-0", error=True)
            elif entry_id <= last_id:
                return create_resp_simple_string("ERR The ID specified in XADD is equal or smaller than the target stream top item", error=True)
        else:
            if entry_id == b"*":
                now_ms = int(time.time() * 1000)
                entry_id = bytes(str(now_ms), 'utf-8') + b"-0"
            elif b"-" in entry_id and b"*" in entry_id:
                entry_id = entry_id.replace(b"*", b"0") if int(entry_id.split(b"-")[0]) > 0 else b"0-1"
        kv_pairs = args[2:]
        entry = {}
        for i in range(0, len(kv_pairs), 2):
            field = kv_pairs[i]
            value = kv_pairs[i + 1]
            entry[field] = value
        entry["id"] = entry_id
        stream.append(entry)
        # notify any global waiters
        with redis_any_cond:
            redis_any_cond.notify_all()
        return create_resp_bulk_string(entry_id)
    
    @command(b"XRANGE")
    def handle_xrange(args, redis_data):
        key = args[0]
        start_id = args[1]
        end_id = args[2]
        if key not in redis_data:
            return create_resp_array([], 0)
        stream = redis_data[key]
        result = []
        if start_id == b"-":
            start_id = b"0-0"
        if end_id == b"+":
            end_id = b"9999999999999-999999"
        for entry in stream:
            entry_id = entry["id"]
            if entry_id >= start_id and entry_id <= end_id:
                result.append(entry)
        outer_elements = []
        for entry in result:
            id_bulk = create_resp_bulk_string(entry["id"])
            kv_serialized = []
            for field, value in entry.items():
                if field == "id":
                    continue
                kv_serialized.append(create_resp_bulk_string(field))
                kv_serialized.append(create_resp_bulk_string(value))
            kv_array = create_resp_raw_array(kv_serialized)
            inner = create_resp_raw_array([id_bulk, kv_array])
            outer_elements.append(inner)
        return create_resp_raw_array(outer_elements)
    
    @command(b"XREAD")
    def handle_xread(args, redis_data):
        # Support optional: BLOCK <ms> STREAMS key1 key2 ... id1 id2 ...
        block_ms = None
        idx = 0
        if args and args[0].upper() == b"BLOCK":
            block_ms = int(args[1])
            idx = 2
        idx += 1
        remaining = args[idx:]

        n = len(remaining) // 2
        keys = remaining[:n]
        ids = remaining[n:]

        deadline = None
        if block_ms is not None and block_ms > 0:
            deadline = time.time() + (block_ms / 1000.0)

        # compute baseline ids now: support '$' meaning "only entries after current max at call time"
        baseline_ids = {}
        for key, sid in zip(keys, ids):
            if sid == b"$":
                stream = redis_data.get(key, [])
                if stream and len(stream) > 0:
                    baseline_ids[key] = stream[-1].get("id", b"0-0")
                else:
                    baseline_ids[key] = b"0-0"
            elif sid == b"-":
                baseline_ids[key] = b"0-0"
            elif sid == b"+":
                baseline_ids[key] = b"9999999999999-999999"
            else:
                baseline_ids[key] = sid

        def collect_result_once():
            outer_streams = []
            any_found = False
            for key in keys:
                start_id = baseline_ids.get(key, b"0-0")

                entries_serialized = []
                stream = redis_data.get(key, [])
                for entry in stream:
                    entry_id = entry.get("id")
                    if entry_id is None:
                        continue
                    if entry_id > start_id:
                        any_found = True
                        # serialize this entry as [id, [field,value,...]]
                        id_bulk = create_resp_bulk_string(entry_id)
                        kv_serialized = []
                        for field, value in entry.items():
                            if field == "id":
                                continue
                            kv_serialized.append(create_resp_bulk_string(field))
                            kv_serialized.append(create_resp_bulk_string(value))
                        kv_array = create_resp_raw_array(kv_serialized)
                        inner = create_resp_raw_array([id_bulk, kv_array])
                        entries_serialized.append(inner)

                entries_array = create_resp_raw_array(entries_serialized)
                stream_array = create_resp_raw_array([create_resp_bulk_string(key), entries_array])
                outer_streams.append(stream_array)

            return any_found, outer_streams

        # first-pass: try to collect immediately
        found, outer_streams = collect_result_once()
        if found or block_ms is None:
            return create_resp_raw_array(outer_streams)

        # need to block until new entries arrive or timeout
        while True:
            remaining = None
            if deadline is not None:
                remaining = deadline - time.time()
                if remaining <= 0:
                    break
            with redis_any_cond:
                if remaining is None:
                    redis_any_cond.wait()
                else:
                    redis_any_cond.wait(remaining)
            found, outer_streams = collect_result_once()
            if found:
                return create_resp_raw_array(outer_streams)

        return create_resp_array([], -1)

    def handle_client(conn: socket.socket):
        transaction = False
        transaction_queue = deque()
        try:
            while True:
                cmd = conn.recv(4096)
                if not cmd:
                    break
                tokens = parse_resp(cmd)
                if not tokens:
                    break
                cmd_name = tokens[0].upper()
                args = tokens[1:]

                # handle MULTI/DISCARD/EXEC locally per connection
                if cmd_name == b"MULTI":
                    transaction = True
                    transaction_queue.clear()
                    conn.send(create_resp_simple_string("OK"))
                    continue

                if cmd_name == b"DISCARD":
                    if transaction:
                        transaction = False
                        transaction_queue.clear()
                        conn.send(create_resp_simple_string("OK"))
                    else:
                        conn.send(create_resp_simple_string("ERR DISCARD without MULTI", error=True))
                    continue

                if cmd_name == b"EXEC":
                    if not transaction:
                        conn.send(create_resp_simple_string("ERR EXEC without MULTI", error=True))
                        continue
                    # execute queued commands and collect their serialized replies
                    replies = []
                    for qtokens in transaction_queue:
                        qname = qtokens[0].upper()
                        qargs = qtokens[1:]
                        qhandler = COMMANDS.get(qname)
                        if qhandler:
                            try:
                                r = qhandler(qargs, redis_data)
                                replies.append(r if r is not None else b"$-1\r\n")
                            except Exception as e:
                                replies.append(create_resp_simple_string(f"ERR {e}", error=True))
                        else:
                            replies.append(create_resp_simple_string("ERR unknown command", error=True))
                    resp = b"*" + str(len(replies)).encode() + b"\r\n" + b"".join(replies)
                    conn.send(resp)
                    transaction = False
                    transaction_queue.clear()
                    continue

                # If in a transaction, queue the command and reply with QUEUED
                if transaction:
                    transaction_queue.append(tokens)
                    conn.send(create_resp_simple_string("QUEUED"))
                    continue

                # normal immediate execution
                handler = COMMANDS.get(cmd_name)
                if handler:
                    try:
                        reply = handler(args, redis_data)
                        if reply:
                            conn.send(reply)
                    except Exception:
                        conn.send(create_resp_simple_string("ERR internal error", error=True))
                    continue

                # unknown command -> return error and close
                conn.send(create_resp_simple_string("ERR unknown command", error=True))
                break
        finally:
            conn.close()

    def create_resp_array(items: list, count: int) -> bytes:
        if count == -1:
            return b"*-1\r\n"
        resp = b"*" + str(count).encode() + b"\r\n"
        for item in items:
            resp += create_resp_bulk_string(item)
        return resp

    def create_resp_raw_array(elements: list) -> bytes:
        """Create a RESP array from already-serialized RESP element bytes.

        Each element in `elements` should be a full RESP value (e.g. a bulk string like
        b"$3\r\nfoo\r\n" or an array like b"*2\r\n$3\r\n...\r\n"). This lets us compose
        nested arrays without double-wrapping.
        """
        resp = b"*" + str(len(elements)).encode() + b"\r\n"
        for el in elements:
            resp += el
        return resp

    def create_resp_simple_string(message: str, error: bool = False) -> bytes:
        if error:
            return b"-" + message.encode() + b"\r\n"
        return b"+" + message.encode() + b"\r\n"
    
    def create_resp_integer(number: int) -> bytes:
        return b":" + str(number).encode() + b"\r\n"

    def create_resp_bulk_string(message: bytes) -> bytes:
        if not message:
            return b"$-1\r\n"
        return b"$" + str(len(message)).encode() + b"\r\n" + message + b"\r\n"

    while True:
        connection, _ = server_socket.accept()  # wait for client
        t = threading.Thread(target=handle_client, args=(connection,), daemon=True)
        t.start()


if __name__ == "__main__":
    main()
