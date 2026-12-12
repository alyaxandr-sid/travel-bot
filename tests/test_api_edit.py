import asyncio
import hashlib
import hmac
import json
import os
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import urlencode
from pydantic import ValidationError

os.environ.setdefault("BOT_TOKEN", "123456:TestTokenForUnitTests")
os.environ.setdefault("GEMINI_API_KEY", "test-api-key")

import app


def make_init_data(user_id: int) -> str:
    values = {
        "auth_date": str(int(time.time())),
        "user": json.dumps({"id": user_id}, separators=(",", ":")),
    }
    check_string = "\n".join(f"{key}={value}" for key, value in sorted(values.items()))
    secret_key = hmac.new(b"WebAppData", app.BOT_TOKEN.encode(), hashlib.sha256).digest()
    values["hash"] = hmac.new(secret_key, check_string.encode(), hashlib.sha256).hexdigest()
    return urlencode(values)


class EventEditTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.temp_dir.name, "events.db")
        with patch.object(app, "DB_PATH", self.db_path):
            asyncio.run(app.init_db())
            asyncio.run(self._insert_event())

    def tearDown(self):
        self.temp_dir.cleanup()

    async def _insert_event(self):
        import aiosqlite

        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                INSERT INTO events (
                    id, chat_id, title, start_time, location, notes, raw_text,
                    agent_fields, is_missing, reason
                ) VALUES (1, 12345, 'Old title', '2026-12-20 10:00', 'Old place',
                          'Old notes', 'source text', '[\"location\", \"carrier\"]', 0, 'Old reason')
                """
            )
            await db.commit()

    async def _mark_event_missing(self):
        import aiosqlite

        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("UPDATE events SET is_missing = 1 WHERE id = 1")
            await db.commit()

    async def _read_event(self) -> dict:
        import aiosqlite

        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute("SELECT * FROM events WHERE id = 1") as cur:
                return dict(await cur.fetchone())

    def _request(self, user_id: int = 12345):
        return SimpleNamespace(headers={"X-Telegram-Init-Data": make_init_data(user_id)})

    def _update(self, payload: app.EventEditRequest, user_id: int = 12345):
        async def run():
            with patch.object(app, "DB_PATH", self.db_path):
                return await app.api_update_event(1, payload, self._request(user_id))

        return asyncio.run(run())

    def test_edit_updates_and_clears_user_fields_without_touching_source_data(self):
        result = self._update(
            app.EventEditRequest(
                title="Corrected title",
                start_time="2026-12-21T11:30",
                location="",
            )
        )

        with patch.object(app, "DB_PATH", self.db_path):
            event = asyncio.run(self._read_event())

        self.assertEqual(result, {"ok": True})
        self.assertEqual(event["title"], "Corrected title")
        self.assertEqual(event["start_time"], "2026-12-21 11:30")
        self.assertEqual(event["location"], "")
        self.assertEqual(event["notes"], "Old notes")
        self.assertEqual(event["raw_text"], "source text")
        self.assertEqual(json.loads(event["agent_fields"]), ["carrier"])

    def test_edit_is_restricted_to_the_event_chat(self):
        with self.assertRaises(app.HTTPException) as raised:
            self._update(app.EventEditRequest(title="Changed"), user_id=54321)

        with patch.object(app, "DB_PATH", self.db_path):
            event = asyncio.run(self._read_event())

        self.assertEqual(raised.exception.status_code, 403)
        self.assertEqual(event["title"], "Old title")

    def test_missing_event_reason_can_be_edited_but_type_cannot(self):
        with patch.object(app, "DB_PATH", self.db_path):
            asyncio.run(self._mark_event_missing())

        self._update(app.EventEditRequest(reason="Updated reason"))
        with patch.object(app, "DB_PATH", self.db_path):
            event = asyncio.run(self._read_event())

        self.assertEqual(event["reason"], "Updated reason")
        with self.assertRaises(app.HTTPException) as raised:
            self._update(app.EventEditRequest(event_type="hotel"))
        self.assertEqual(raised.exception.status_code, 422)

    def test_internal_fields_are_rejected_by_edit_model(self):
        with self.assertRaises(ValidationError):
            app.EventEditRequest.model_validate({"chat_id": 54321, "title": "Changed"})


if __name__ == "__main__":
    unittest.main()