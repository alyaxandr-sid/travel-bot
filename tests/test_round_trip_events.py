import os
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

os.environ.setdefault("BOT_TOKEN", "123456:TestTokenForUnitTests")
os.environ.setdefault("GEMINI_API_KEY", "test-api-key")

import app


class RoundTripEventTests(unittest.IsolatedAsyncioTestCase):
    def test_parsed_summary_formats_flight_details(self):
        summary = app.format_parsed_summary(app.ParsedEvent(
            event_type="flight",
            title="Podgorica -> Catania",
            start_time="2026-11-17 23:20",
            end_time="2026-11-18 00:55",
            location="Podgorica",
        ))

        self.assertEqual(
            summary,
            "✅ Распознано: Перелет ✈️\n\n"
            "Название:    <b>Podgorica -&gt; Catania</b>\n"
            "Начало:        <b>17.11.2026 23:20</b>\n"
            "Окончание:  <b>18.11.2026 00:55</b>\n\n"
            "Локация: Podgorica",
        )

    async def test_gemini_parser_returns_both_directions_from_json_array(self):
        response = SimpleNamespace(text=json.dumps([
            {
                "event_type": "flight",
                "title": "Podgorica -> Barcelona",
                "start_time": "2026-07-01 10:00",
            },
            {
                "event_type": "flight",
                "title": "Barcelona -> Podgorica",
                "start_time": "2026-07-08 14:00",
            },
        ]))
        with patch.object(
            app.gemini_client.aio.models,
            "generate_content",
            new=AsyncMock(return_value=response),
        ) as generate_content:
            events = await app.parse_events_with_gemini(images_bytes=[(b"ticket", "image/jpeg")])

        prompt = generate_content.await_args.kwargs["contents"][0]
        self.assertIn("Верни JSON-массив", prompt)
        self.assertIn("билет туда и обратно", prompt)
        self.assertEqual([event.title for event in events], [
            "Podgorica -> Barcelona",
            "Barcelona -> Podgorica",
        ])

    async def test_one_message_creates_outbound_and_return_events(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "events.db"
            parsed_events = [
                app.ParsedEvent(
                    event_type="flight",
                    title="Podgorica -> Barcelona",
                    start_time="2026-07-01 10:00",
                    end_time="2026-07-01 12:00",
                    location="Podgorica",
                    dest_location="Barcelona",
                    flight_number="AB123",
                ),
                app.ParsedEvent(
                    event_type="flight",
                    title="Barcelona -> Podgorica",
                    start_time="2026-07-08 14:00",
                    end_time="2026-07-08 16:00",
                    location="Barcelona",
                    dest_location="Podgorica",
                    flight_number="AB124",
                ),
            ]
            with patch.object(app, "DB_PATH", str(db_path)):
                await app.init_db()
                with patch.object(
                    app,
                    "parse_events_with_gemini",
                    new=AsyncMock(return_value=parsed_events),
                ), patch.object(app.bot, "send_message", new=AsyncMock()):
                    await app.process_triggered_message(
                        chat_id=123,
                        reply_to_message_id=456,
                        text_content="Round-trip ticket",
                        file_ids=[],
                        chat_type="private",
                    )
                    await app.process_triggered_message(
                        chat_id=123,
                        reply_to_message_id=456,
                        text_content="Round-trip ticket",
                        file_ids=[],
                        chat_type="private",
                    )

                async with app.aiosqlite.connect(db_path) as db:
                    db.row_factory = app.aiosqlite.Row
                    async with db.execute(
                        "SELECT title, start_time, flight_number FROM events WHERE chat_id = ? ORDER BY start_time",
                        (123,),
                    ) as cursor:
                        events = [dict(row) for row in await cursor.fetchall()]

        self.assertEqual(len(events), 2)
        self.assertEqual(
            [event["title"] for event in events],
            ["Podgorica -> Barcelona", "Barcelona -> Podgorica"],
        )
        self.assertEqual([event["flight_number"] for event in events], ["AB123", "AB124"])


if __name__ == "__main__":
    unittest.main()