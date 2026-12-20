import os, signal, socket, subprocess, threading, time

BINARY = "./my_redis_server"
PORT = 16379
DB_PATH = "test_dump.my_rdb"

if os.path.exists(DB_PATH):
    os.remove(DB_PATH)

def encode_resp(*args):
    out = f"*{len(args)}\r\n".encode()
    for a in args:
        b = a.encode() if isinstance(a, str) else a
        out += f"${len(b)}\r\n".encode() + b + b"\r\n"
    return out

def read_line(sb):
    idx = sb["buf"].find(b"\r\n")
    while idx == -1:
        chunk = sb["sock"].recv(4096)
        if not chunk:
            raise EOFError("Connection closed")
        sb["buf"] += chunk
        idx = sb["buf"].find(b"\r\n")
    line = sb["buf"][:idx]
    sb["buf"] = sb["buf"][idx + 2:]
    return line

def read_exact(sb, n):
    while len(sb["buf"]) < n:
        chunk = sb["sock"].recv(4096)
        if not chunk:
            raise EOFError("Connection closed")
        sb["buf"] += chunk
    out = sb["buf"][:n]
    sb["buf"] = sb["buf"][n:]
    return out

def read_resp(sb):
    line = read_line(sb)
    prefix, body = chr(line[0]), line[1:]
    if prefix == "+": return ("simple", body.decode())
    if prefix == "-": return ("error", body.decode())
    if prefix == ":": return ("int", int(body.decode()))
    if prefix == "$":
        n = int(body.decode())
        if n == -1: return ("null", None)
        val = read_exact(sb, n)
        assert read_exact(sb, 2) == b"\r\n"
        return ("bulk", val)
    if prefix == "*":
        n = int(body.decode())
        return ("array", [read_resp(sb) for _ in range(n)])
    raise AssertionError(f"Unexpected RESP: {line!r}")

def cmd(sb, *args):
    sb["sock"].sendall(encode_resp(*args))
    return read_resp(sb)

def start_server():
    p = subprocess.Popen([BINARY, str(PORT), DB_PATH], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    for _ in range(50):
        try:
            with socket.create_connection(("127.0.0.1", PORT), timeout=0.5):
                return p
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("Server failed to start")

def connect():
    return {"sock": socket.create_connection(("127.0.0.1", PORT), timeout=5.0), "buf": b""}

proc = start_server()
try:
    sb = connect()
    assert cmd(sb, "FLUSHALL") == ("simple", "OK")
    assert cmd(sb, "PING") == ("simple", "PONG")
    assert cmd(sb, "ECHO", "Hello World") == ("bulk", b"Hello World")

    # Binary-safe KV and TTL
    weird = b"line1\r\nline2\x00\"quoted\""
    assert cmd(sb, "SET", "bin", weird) == ("simple", "OK")
    assert cmd(sb, "GET", "bin") == ("bulk", weird)
    assert cmd(sb, "SET", "ttl:keep", "alive") == ("simple", "OK")
    assert cmd(sb, "EXPIRE", "ttl:keep", "5") == ("int", 1)
    assert cmd(sb, "SET", "ttl:drop", "gone") == ("simple", "OK")
    assert cmd(sb, "EXPIRE", "ttl:drop", "1") == ("int", 1)

    # Lists and WRONGTYPE
    assert cmd(sb, "RPUSH", "L", "a", "b", "c") == ("int", 3)
    assert [x[1] for x in cmd(sb, "LGET", "L")[1]] == [b"a", b"b", b"c"]
    assert cmd(sb, "LPUSH", "L", "start") == ("int", 4)
    assert cmd(sb, "LINDEX", "L", "-1") == ("bulk", b"c")
    assert cmd(sb, "GET", "L")[0] == "error"

    # Hashes
    assert cmd(sb, "HSET", "u:1", "name", "Alice", "age", "30") == ("int", 2)
    assert cmd(sb, "HSET", "u:1", "age", "31") == ("int", 0)
    assert cmd(sb, "HGET", "u:1", "age") == ("bulk", b"31")
    assert cmd(sb, "HLEN", "u:1") == ("int", 2)

    # Pipelining and TCP fragmentation
    sb["sock"].sendall(b'ECHO "hi"\r\nSET pipe:k "val"\nGET pipe:k\r\n')
    assert read_resp(sb) == ("bulk", b"hi")
    assert read_resp(sb) == ("simple", "OK")
    assert read_resp(sb) == ("bulk", b"val")

    frag = encode_resp("SET", "frag", "split across packets")
    sb["sock"].sendall(frag[:len(frag)//2])
    time.sleep(0.05)
    sb["sock"].sendall(frag[len(frag)//2:])
    assert read_resp(sb) == ("simple", "OK")

    # 8 concurrent clients
    errs = []
    def worker(tid):
        try:
            c = connect()
            for i in range(50):
                assert cmd(c, "SET", f"c:{tid}:{i}", str(i)) == ("simple", "OK")
                assert cmd(c, "RPUSH", f"cl:{tid}", str(i))[0] == "int"
            c["sock"].close()
        except Exception as e:
            errs.append(e)
    threads = [threading.Thread(target=worker, args=(t,)) for t in range(8)]
    for t in threads: t.start()
    for t in threads: t.join()
    assert not errs, errs

    # Malformed RESP returns error without crashing
    bad = connect()
    bad["sock"].sendall(b"*2\r\nBAD\r\n")
    assert read_resp(bad)[0] == "error"
    bad["sock"].close()
    sb["sock"].close()
finally:
    proc.send_signal(signal.SIGTERM)
    out, err = proc.communicate(timeout=5)
    if proc.returncode != 0:
        print(f"rc={proc.returncode}\nSTDOUT:\n{out}\nSTDERR:\n{err}")
    assert proc.returncode == 0

time.sleep(1.2)
proc2 = start_server()
try:
    sb = connect()
    assert cmd(sb, "GET", "bin") == ("bulk", b"line1\r\nline2\x00\"quoted\"")
    assert cmd(sb, "GET", "ttl:keep") == ("bulk", b"alive")
    assert cmd(sb, "GET", "ttl:drop") == ("null", None)
    assert cmd(sb, "LLEN", "cl:0") == ("int", 50)
    sb["sock"].close()
    print("ALL TESTS PASSED")
finally:
    proc2.send_signal(signal.SIGINT)
    out, err = proc2.communicate(timeout=5)
    if proc2.returncode != 0:
        print(f"rc={proc2.returncode}\nSTDOUT:\n{out}\nSTDERR:\n{err}")
    assert proc2.returncode == 0
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)