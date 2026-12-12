import hashlib
import hmac
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import urlencode

import aiosqlite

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


class DatabaseBackupTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "live.db"
        with patch.object(app, "DB_PATH", str(self.db_path)):
            await app.init_db()
            async with aiosqlite.connect(self.db_path) as db:
                await db.execute(
                    "INSERT INTO events (chat_id, title) VALUES (?, ?)",
                    (123, "Backup source event"),
                )
                await db.commit()

    async def asyncTearDown(self):
        self.temp_dir.cleanup()

    async def _read_titles(self) -> list[str]:
        async with aiosqlite.connect(self.db_path) as db:
            async with db.execute("SELECT title FROM events ORDER BY id") as cursor:
                return [row[0] for row in await cursor.fetchall()]

    async def test_restore_replaces_live_database_with_valid_snapshot(self):
        backup_path = Path(self.temp_dir.name) / "backup.db"
        with patch.object(app, "DB_PATH", str(self.db_path)):
            backup = await app.create_database_snapshot()
            backup_path.write_bytes(backup)

            async with aiosqlite.connect(self.db_path) as db:
                await db.execute("DELETE FROM events")
                await db.execute(
                    "INSERT INTO events (chat_id, title) VALUES (?, ?)",
                    (456, "Current event"),
                )
                await db.commit()

            await app.restore_database_from_file(backup_path)

        self.assertEqual(await self._read_titles(), ["Backup source event"])

    async def test_invalid_snapshot_is_rejected_without_changing_live_database(self):
        invalid_path = Path(self.temp_dir.name) / "invalid.db"
        invalid_path.write_bytes(b"not a sqlite database")

        with patch.object(app, "DB_PATH", str(self.db_path)):
            with self.assertRaises(ValueError):
                await app.restore_database_from_file(invalid_path)

        self.assertEqual(await self._read_titles(), ["Backup source event"])

    async def test_backup_api_sends_timestamped_copy_to_requested_chat(self):
        request = SimpleNamespace(headers={"X-Telegram-Init-Data": make_init_data(123)})
        with patch.object(app, "DB_PATH", str(self.db_path)), \
             patch.object(app, "enforce_api_rate_limit"), \
             patch.object(app.bot, "send_document", new=AsyncMock()) as send_document:
            result = await app.api_create_database_backup(app.DatabaseActionRequest(chat_id=123), request)

        self.assertTrue(result["ok"])
        self.assertRegex(result["filename"], r"^travel-bot-backup-\d{8}T\d{6}Z\.sqlite3$")
        send_document.assert_awaited_once()
        sent = send_document.await_args.kwargs
        self.assertEqual(sent["chat_id"], 123)
        self.assertIn("Создана:", sent["caption"])
        self.assertIn("данные всех чатов", sent["caption"])
        self.assertEqual(
            sent["reply_markup"].inline_keyboard[0][0].callback_data,
            "dbrestore:start",
        )

    async def test_mini_app_has_no_standalone_restore_control_or_instruction_api(self):
        html = (await app.webapp_ui()).body.decode()

        self.assertNotIn("startDatabaseRestore", html)
        self.assertNotIn("/api/database/restore/start", html)
        self.assertNotIn("/api/database/restore/start", {route.path for route in app.app.routes})

    async def test_restore_callback_requires_confirmation_and_restores_selected_file(self):
        with patch.object(app, "DB_PATH", str(self.db_path)):
            backup = await app.create_database_snapshot()
            async with aiosqlite.connect(self.db_path) as db:
                await db.execute("DELETE FROM events")
                await db.execute(
                    "INSERT INTO events (chat_id, title) VALUES (?, ?)",
                    (456, "Current event"),
                )
                await db.commit()

            message = SimpleNamespace(
                document=SimpleNamespace(
                    file_name="travel-bot-backup-20261212T221300Z.sqlite3",
                    file_size=len(backup),
                    file_id="backup-file-id",
                ),
                caption="Резервная копия базы Travel Bot\nСоздана: 2026-12-12 22:13:00 UTC",
                chat=SimpleNamespace(id=123),
                edit_reply_markup=AsyncMock(),
            )
            user = SimpleNamespace(id=123)
            select_callback = SimpleNamespace(
                message=message,
                from_user=user,
                data="dbrestore:start",
                answer=AsyncMock(),
            )
            with patch.object(app, "authorize_chat_access", new=AsyncMock()):
                await app.handle_database_restore(select_callback)

            confirmation_markup = message.edit_reply_markup.await_args.kwargs["reply_markup"]
            confirmation_data = confirmation_markup.inline_keyboard[0][0].callback_data
            self.assertTrue(confirmation_data.startswith("dbrestore:confirm:123:"))

            confirm_callback = SimpleNamespace(
                message=message,
                from_user=user,
                data=confirmation_data,
                answer=AsyncMock(),
            )

            async def download_selected_backup(file_path, destination):
                Path(destination).write_bytes(backup)

            with patch.object(app, "DB_PATH", str(self.db_path)), \
                 patch.object(app, "authorize_chat_access", new=AsyncMock()), \
                 patch.object(app.bot, "get_file", new=AsyncMock(return_value=SimpleNamespace(
                     file_path="backup/file.sqlite3", file_size=len(backup)
                 ))), \
                 patch.object(app.bot, "download_file", new=AsyncMock(side_effect=download_selected_backup)), \
                 patch.object(app.bot, "send_message", new=AsyncMock()) as send_message:
                await app.handle_database_restore(confirm_callback)

        self.assertEqual(await self._read_titles(), ["Backup source event"])
        restored_markup = message.edit_reply_markup.await_args.kwargs["reply_markup"]
        self.assertEqual(
            restored_markup.inline_keyboard[0][0].callback_data,
            "dbrestore:start",
        )
        send_message.assert_awaited_once()
        self.assertIn("База восстановлена", send_message.await_args.args[1])


if __name__ == "__main__":
    unittest.main()