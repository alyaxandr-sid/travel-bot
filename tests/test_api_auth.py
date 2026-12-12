import asyncio
import hashlib
import hmac
import json
import os
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import urlencode

os.environ.setdefault("BOT_TOKEN", "123456:TestTokenForUnitTests")
os.environ.setdefault("GEMINI_API_KEY", "test-api-key")

import app


def make_init_data(user_id: int, auth_date: int | None = None) -> str:
    values = {
        "auth_date": str(auth_date if auth_date is not None else int(time.time())),
        "user": json.dumps({"id": user_id}, separators=(",", ":")),
    }
    check_string = "\n".join(f"{key}={value}" for key, value in sorted(values.items()))
    secret_key = hmac.new(b"WebAppData", app.BOT_TOKEN.encode(), hashlib.sha256).digest()
    values["hash"] = hmac.new(secret_key, check_string.encode(), hashlib.sha256).hexdigest()
    return urlencode(values)


class MiniAppAuthTests(unittest.TestCase):
    def test_valid_init_data_returns_authenticated_user(self):
        user = app.validate_telegram_init_data(make_init_data(12345))

        self.assertEqual(user["id"], 12345)

    def test_tampered_init_data_is_rejected(self):
        signed = make_init_data(12345)

        with self.assertRaises(app.HTTPException) as raised:
            app.validate_telegram_init_data(f"{signed}&query_id=forged")

        self.assertEqual(raised.exception.status_code, 401)

    def test_expired_init_data_is_rejected(self):
        expired_date = int(time.time()) - app.MAX_INIT_DATA_AGE_SECONDS - 1

        with self.assertRaises(app.HTTPException) as raised:
            app.validate_telegram_init_data(make_init_data(12345, expired_date))

        self.assertEqual(raised.exception.status_code, 401)

    def test_private_chat_is_accessible_only_to_matching_user(self):
        asyncio.run(app.authorize_chat_access(12345, 12345))

        with self.assertRaises(app.HTTPException) as raised:
            asyncio.run(app.authorize_chat_access(12345, 54321))

        self.assertEqual(raised.exception.status_code, 403)

    def test_group_access_requires_admin_or_creator(self):
        async def check_status(status: str) -> None:
            with patch.object(
                app.bot,
                "get_chat_member",
                new=AsyncMock(return_value=SimpleNamespace(status=status)),
            ):
                await app.authorize_chat_access(-100123, 54321)

        asyncio.run(check_status("administrator"))
        asyncio.run(check_status("creator"))

        with self.assertRaises(app.HTTPException) as raised:
            asyncio.run(check_status("member"))

        self.assertEqual(raised.exception.status_code, 403)

    def test_file_id_must_match_a_stored_id_exactly(self):
        event = {"file_ids": '["file_123"]', "source_file_id": ""}

        self.assertTrue(app.event_contains_file_id(event, "file_123"))
        self.assertFalse(app.event_contains_file_id(event, "file_12"))


if __name__ == "__main__":
    unittest.main()