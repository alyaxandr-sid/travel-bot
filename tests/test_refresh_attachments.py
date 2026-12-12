import os
import unittest
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, call, patch

os.environ.setdefault("BOT_TOKEN", "123456:TestTokenForUnitTests")
os.environ.setdefault("GEMINI_API_KEY", "test-api-key")

import app


class RefreshAttachmentTests(unittest.IsolatedAsyncioTestCase):
    async def test_downloads_source_attachments_without_duplicate_ids(self):
        event = {
            "file_id": "current-file",
            "file_ids": '["current-file"]',
            "source_file_id": "source-file-1",
            "source_file_ids_json": '["source-file-1", "source-file-2"]',
        }
        with patch.object(
            app.bot,
            "get_file",
            new=AsyncMock(
                side_effect=lambda file_id: SimpleNamespace(file_path=f"{file_id}.jpg")
            ),
        ) as get_file, patch.object(
            app.bot,
            "download_file",
            new=AsyncMock(side_effect=lambda path: BytesIO(path.encode())),
        ):
            downloaded = await app.download_event_images(event)

        self.assertEqual(
            downloaded,
            [
                (b"current-file.jpg", "image/jpeg"),
                (b"source-file-1.jpg", "image/jpeg"),
                (b"source-file-2.jpg", "image/jpeg"),
            ],
        )
        self.assertEqual(
            get_file.await_args_list,
            [call("current-file"), call("source-file-1"), call("source-file-2")],
        )


if __name__ == "__main__":
    unittest.main()