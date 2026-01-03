# Copyright (c) 2024 Microsoft Corporation.
# Licensed under the MIT License

"""A module containing 'JsonPipelineCache' model."""

import asyncio
import json
from typing import Any

from graphrag.cache.pipeline_cache import PipelineCache
from graphrag.storage.pipeline_storage import PipelineStorage


class JsonPipelineCache(PipelineCache):
    """File pipeline cache class definition."""

    _storage: PipelineStorage
    _encoding: str
    _key_locks: dict[str, asyncio.Lock]

    def __init__(self, storage: PipelineStorage, encoding="utf-8"):
        """Init method definition."""
        self._storage = storage
        self._encoding = encoding
        self._key_locks = {}

    def _get_key_lock(self, key: str) -> asyncio.Lock:
        """Get or create a lock for the given key."""
        if key not in self._key_locks:
            self._key_locks[key] = asyncio.Lock()
        return self._key_locks[key]

    async def get(self, key: str) -> str | None:
        """Get method definition."""
        async with self._get_key_lock(key):
            if await self.has(key):
                try:
                    data = await self._storage.get(key, encoding=self._encoding)
                    data = json.loads(data)
                except UnicodeDecodeError:
                    await self._storage.delete(key)
                    return None
                except json.decoder.JSONDecodeError:
                    await self._storage.delete(key)
                    return None
                else:
                    return data.get("result")

            return None

    async def set(self, key: str, value: Any, debug_data: dict | None = None) -> None:
        """Set method definition."""
        if value is None:
            return
        async with self._get_key_lock(key):
            data = {"result": value, **(debug_data or {})}
            await self._storage.set(
                key, json.dumps(data, ensure_ascii=False), encoding=self._encoding
            )

    async def has(self, key: str) -> bool:
        """Has method definition."""
        return await self._storage.has(key)

    async def delete(self, key: str) -> None:
        """Delete method definition."""
        async with self._get_key_lock(key):
            if await self.has(key):
                await self._storage.delete(key)

    async def clear(self) -> None:
        """Clear method definition."""
        await self._storage.clear()

    def child(self, name: str) -> "JsonPipelineCache":
        """Child method definition."""
        return JsonPipelineCache(self._storage.child(name), encoding=self._encoding)
