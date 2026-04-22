# src/client.py
import asyncio
import httpx
from typing import Any


class RaftClient:
    def __init__(self, nodes: list[str], port: int = 8000) -> None:
        self._bases = [f"http://{n}:{port}" for n in nodes]
        self._client = httpx.AsyncClient(follow_redirects=True, timeout=5.0)

    async def write(self, key: str, value: Any) -> dict:
        last_exc: Exception | None = None
        for base in self._bases:
            try:
                resp = await self._client.post(f"{base}/data/{key}", json={"value": value})
                resp.raise_for_status()
                return resp.json()
            except (httpx.HTTPStatusError, httpx.ConnectError, httpx.TimeoutException) as e:
                last_exc = e
        raise RuntimeError(f"all nodes failed: {last_exc}")

    async def read(self, key: str) -> Any:
        last_exc: Exception | None = None
        for base in self._bases:
            try:
                resp = await self._client.get(f"{base}/data/{key}")
                resp.raise_for_status()
                return resp.json().get("value")
            except (httpx.HTTPStatusError, httpx.ConnectError, httpx.TimeoutException) as e:
                last_exc = e
        raise RuntimeError(f"all nodes failed: {last_exc}")

    async def close(self) -> None:
        await self._client.aclose()


async def _demo() -> None:
    nodes = ["raft-0.raft-internal", "raft-1.raft-internal", "raft-2.raft-internal"]
    client = RaftClient(nodes)
    await client.write("greeting", "hello")
    value = await client.read("greeting")
    print(f"greeting = {value}")
    await client.close()


if __name__ == "__main__":
    asyncio.run(_demo())
