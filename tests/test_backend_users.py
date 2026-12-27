import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, call

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bot.bot_app import Backend


class BackendFindOrCreateUserTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.backend = Backend("http://api", "test")
        self.user = {"twitch_id": "123", "id": 7}
        self.search = call("GET", "/channels/channel/users?search=a%2Bb")
        self.create = call("POST", "/channels/channel/users",
                           {"twitch_id": "123", "username": "a+b"})

    async def lookup(self, response):
        self.backend._req = AsyncMock(side_effect=[response, {"id": 55}])
        return await self.backend.find_or_create_user("channel", "123", "a+b")

    async def test_existing_user_in_both_formats(self):
        for response in ([self.user], {"items": [self.user]}):
            with self.subTest(response=response):
                self.assertEqual(await self.lookup(response), 7)
                self.assertEqual(self.backend._req.await_args_list, [self.search])

    async def test_empty_page_creates_without_warning(self):
        with self.assertNoLogs("songbot.bot", "WARNING"):
            self.assertEqual(await self.lookup({"items": []}), 55)
        self.assertEqual(self.backend._req.await_args_list, [self.search, self.create])

    async def test_malformed_response_warns_and_falls_back_to_create(self):
        for response in (None, {}, {"items": "oops"}, ["oops", self.user], {"items": [None]}):
            with self.subTest(response=response):
                with self.assertLogs("songbot.bot", "WARNING"):
                    self.assertEqual(await self.lookup(response), 55)
                self.assertEqual(self.backend._req.await_args_list, [self.search, self.create])
