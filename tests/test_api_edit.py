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
                    agent_fields, is_missing, reason, file_id, file_ids,
                    source_file_id, source_file_ids_json
                ) VALUES (1, 12345, 'Old title', '2026-12-20 10:00', 'Old place',
                          'Old notes', 'source text', '[\"location\", \"carrier\"]', 0,
                          'Old reason', 'file-a', '[\"file-a\", \"file-b\"]',
                          'source-c', '[\"file-a\", \"source-c\"]')
                """
            )
            await db.commit()

    async def _insert_merge_candidate(
        self,
        *,
        chat_id=12345,
        event_type="activity",
        title="Different title",
        start_time="2026-12-22 12:00",
        end_time="2026-12-22 13:00",
        location="Different place",
    ):
        import aiosqlite

        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                """
                INSERT INTO events (
                    chat_id, event_type, title, start_time, end_time, location,
                    terminal, notes, raw_text, file_id, file_ids, source_file_id,
                    source_file_ids_json, source_message_ids_json
                ) VALUES (?, ?, ?, ?, ?, ?, 'Terminal B', 'Other notes', 'Other source',
                          'merge-file', '[\"merge-file\"]', 'merge-source-file',
                          '[\"merge-source-file\"]', '[99, 100]')
                """,
                (chat_id, event_type, title, start_time, end_time, location),
            )
            await db.commit()
            return cursor.lastrowid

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

    def test_edit_can_select_visible_attachments_without_changing_original_files(self):
        result = self._update(app.EventEditRequest(display_file_ids=["source-c", "file-a"]))

        with patch.object(app, "DB_PATH", self.db_path):
            event = asyncio.run(self._read_event())
            fetched = asyncio.run(app.fetch_chat_events(12345))[0]

        self.assertEqual(result, {"ok": True})
        self.assertEqual(json.loads(event["display_file_ids_json"]), ["file-a", "source-c"])
        self.assertEqual(event["file_ids"], '["file-a", "file-b"]')
        self.assertEqual(event["source_file_ids_json"], '["file-a", "source-c"]')
        self.assertEqual(fetched["available_file_ids"], ["file-a", "file-b", "source-c"])
        self.assertEqual(fetched["display_file_ids"], ["file-a", "source-c"])

    def test_edit_rejects_attachment_ids_not_belonging_to_event(self):
        with self.assertRaises(app.HTTPException) as raised:
            self._update(app.EventEditRequest(display_file_ids=["other-chat-file"]))

        with patch.object(app, "DB_PATH", self.db_path):
            event = asyncio.run(self._read_event())

        self.assertEqual(raised.exception.status_code, 422)
        self.assertIsNone(event["display_file_ids_json"])

    def test_edit_modal_renders_attachment_visibility_controls(self):
        html = asyncio.run(app.webapp_ui()).body.decode()

        self.assertIn("edit-attachments-title", html)
        self.assertIn("data-display-file-id", html)
        self.assertIn("payload.display_file_ids", html)
        self.assertIn("allFileIds.indexOf(fid) + 1", html)
        self.assertIn("🖼 Скрин ${screenNumber}", html)

    def test_merge_keeps_current_key_fields_and_combines_other_values_and_sources(self):
        candidate_id = asyncio.run(self._insert_merge_candidate())
        result = self._update(
            app.EventEditRequest(merge_event_id=candidate_id, notes="Manually corrected note")
        )

        async def read_events():
            import aiosqlite

            async with aiosqlite.connect(self.db_path) as db:
                db.row_factory = aiosqlite.Row
                async with db.execute("SELECT * FROM events ORDER BY id") as cursor:
                    return [dict(row) for row in await cursor.fetchall()]

        with patch.object(app, "DB_PATH", self.db_path):
            events = asyncio.run(read_events())
            fetched = asyncio.run(app.fetch_chat_events(12345))[0]

        self.assertEqual(result, {"ok": True})
        self.assertEqual(len(events), 1)
        merged = events[0]
        self.assertEqual(merged["id"], 1)
        self.assertEqual(merged["title"], "Old title")
        self.assertEqual(merged["start_time"], "2026-12-20 10:00")
        self.assertEqual(merged["end_time"], "2026-12-22 13:00")
        self.assertEqual(merged["location"], "Old place")
        self.assertEqual(merged["terminal"], "Terminal B")
        self.assertEqual(merged["notes"], "Manually corrected note | Other notes")
        self.assertEqual(merged["raw_text"], "source text | Other source")
        self.assertEqual(set(json.loads(merged["source_message_ids_json"])), {99, 100})
        self.assertEqual(
            set(fetched["available_file_ids"]),
            {"file-a", "file-b", "source-c", "merge-file", "merge-source-file"},
        )
        self.assertEqual(set(fetched["display_file_ids"]), set(fetched["available_file_ids"]))

    def test_merge_orders_screens_by_original_chat_message_order(self):
        candidate_id = asyncio.run(self._insert_merge_candidate())

        async def seed_raw_messages():
            import aiosqlite

            async with aiosqlite.connect(self.db_path) as db:
                await db.executemany(
                    """
                    INSERT INTO raw_messages (
                        chat_id, message_id, media_group_id, text_content, file_ids_json, created_at
                    ) VALUES (?, ?, '', '', ?, '2026-12-01T00:00:00+00:00')
                    """,
                    [
                        (12345, 10, '["merge-file", "merge-source-file"]'),
                        (12345, 20, '["file-a", "file-b", "source-c"]'),
                    ],
                )
                await db.commit()

        asyncio.run(seed_raw_messages())
        self._update(app.EventEditRequest(merge_event_id=candidate_id))

        with patch.object(app, "DB_PATH", self.db_path):
            event = asyncio.run(self._read_event())
            fetched = asyncio.run(app.fetch_chat_events(12345))[0]

        expected_ids = ["merge-file", "merge-source-file", "file-a", "file-b", "source-c"]
        self.assertEqual(json.loads(event["source_file_ids_json"]), expected_ids)
        self.assertEqual(fetched["available_file_ids"], expected_ids)
        self.assertEqual(fetched["display_file_ids"], expected_ids)

    def test_merge_rejects_candidate_from_another_chat(self):
        candidate_id = asyncio.run(self._insert_merge_candidate(chat_id=54321))

        with self.assertRaises(app.HTTPException) as raised:
            self._update(app.EventEditRequest(merge_event_id=candidate_id))

        self.assertEqual(raised.exception.status_code, 404)

    def test_merge_rejects_different_event_types(self):
        candidate_id = asyncio.run(self._insert_merge_candidate(event_type="flight"))

        with self.assertRaises(app.HTTPException) as raised:
            self._update(app.EventEditRequest(merge_event_id=candidate_id))

        self.assertEqual(raised.exception.status_code, 422)

    def test_edit_modal_renders_merge_selection(self):
        html = asyncio.run(app.webapp_ui()).body.decode()

        self.assertIn("edit-merge-target", html)
        self.assertIn("Сохранить и объединить", html)


if __name__ == "__main__":
    unittest.main()