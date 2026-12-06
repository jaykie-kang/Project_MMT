"""Client asyncio cho JSON-lines API (C++ control, Java API), tự reconnect."""
import asyncio
import itertools
import json


class LineClient:
    def __init__(self, name, host, port, on_event, on_connect=None):
        self.name, self.host, self.port = name, host, port
        self.on_event, self.on_connect = on_event, on_connect
        self.writer = None
        self._ids = itertools.count(1)
        self._pending: dict[int, asyncio.Future] = {}

    @property
    def connected(self):
        return self.writer is not None

    async def run(self):
        while True:
            try:
                reader, writer = await asyncio.open_connection(self.host, self.port, limit=1 << 24)
            except OSError:
                await asyncio.sleep(1)
                continue
            self.writer = writer
            try:
                if self.on_connect:
                    self.on_connect()
                while True:
                    line = await reader.readline()
                    if not line:
                        break
                    try:
                        msg = json.loads(line)
                    except ValueError:
                        continue
                    fut = self._pending.pop(msg.get("id"), None) if "id" in msg else None
                    if fut and not fut.done():
                        fut.set_result(msg)
                    else:
                        self.on_event(msg)
            except (ConnectionError, asyncio.IncompleteReadError):
                pass
            finally:
                self.writer = None
                for f in self._pending.values():
                    if not f.done():
                        f.set_exception(ConnectionError(f"{self.name} disconnected"))
                self._pending.clear()
                writer.close()
            await asyncio.sleep(1)

    def send(self, obj) -> bool:
        if not self.writer:
            return False
        try:
            self.writer.write((json.dumps(obj, ensure_ascii=False) + "\n").encode())
            return True
        except Exception:
            return False

    async def request(self, obj, timeout=5.0):
        if not self.writer:
            raise ConnectionError(f"{self.name} chưa sẵn sàng")
        rid = next(self._ids)
        fut = asyncio.get_running_loop().create_future()
        self._pending[rid] = fut
        self.send({**obj, "id": rid})
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            self._pending.pop(rid, None)
