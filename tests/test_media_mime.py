import os
import unittest
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

os.environ.setdefault("BOT_TOKEN", "123456:TestTokenForUnitTests")
os.environ.setdefault("GEMINI_API_KEY", "test-api-key")

import app


class MediaMimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_gemini_receives_pdf_and_image_with_their_mime_types(self):
        response = SimpleNamespace(text='{"title":"Trip","start_time":"2026-07-01 10:00"}')
        with patch.object(
            app.gemini_client.aio.models,
            "generate_content",
            new=AsyncMock(return_value=response),
        ) as generate_content:
            await app.parse_with_gemini(
                images_bytes=[
                    (b"%PDF-1.7", "application/pdf"),
                    (b"image-data", "image/png"),
                ]
            )

        parts = generate_content.await_args.kwargs["contents"]
        self.assertEqual(parts[1].inline_data.mime_type, "application/pdf")
        self.assertEqual(parts[1].inline_data.data, b"%PDF-1.7")
        self.assertEqual(parts[2].inline_data.mime_type, "image/png")

    async def test_download_event_images_preserves_pdf_mime_type(self):
        event = {"source_file_id": "ticket-pdf"}
        with patch.object(
            app.bot,
            "get_file",
            new=AsyncMock(return_value=SimpleNamespace(file_path="documents/ticket.pdf")),
        ), patch.object(
            app.bot,
            "download_file",
            new=AsyncMock(return_value=BytesIO(b"%PDF-1.7")),
        ):
            attachments = await app.download_event_images(event)

        self.assertEqual(attachments, [(b"%PDF-1.7", "application/pdf")])


if __name__ == "__main__":
    unittest.main()