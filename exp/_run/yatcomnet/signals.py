"""在 worker 或 SSH 角色进程中读取同一组 Prefect 实验信号."""

import asyncio
import json
import os
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import ProxyHandler, Request, build_opener


class RemoteVariables:
    def __init__(self, api_url: str):
        self.api = api_url.rstrip("/")
        self.opener = build_opener(ProxyHandler({}))

    def request(self, method, path, data=None):
        request = Request(self.api + path, method=method, data=data,
                          headers={"Content-Type": "application/json"})
        with self.opener.open(request, timeout=5) as response:
            return json.load(response)

    async def aget(self, name):
        try:
            result = await asyncio.to_thread(self.request, "GET", "/variables/name/" + quote(name))
        except HTTPError as error:
            if error.code == 404:
                return None
            raise
        return result["value"]

    async def aset(self, name, value):
        payload = json.dumps({"name": name, "value": value}).encode()
        return await asyncio.to_thread(self.request, "POST", "/variables/", payload)


if api_url := os.environ.get("YATCOMNET_ROLE_API"):
    Variable = RemoteVariables(api_url)
else:
    from prefect.variables import Variable
