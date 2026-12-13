import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

os.environ.setdefault("BOT_TOKEN", "123456:TestTokenForUnitTests")
os.environ.setdefault("GEMINI_API_KEY", "test-api-key")

import app


class EventMergeTests(unittest.IsolatedAsyncioTestCase):
    def test_flight_matching_rejects_other_dates_and_different_flight_numbers(self):
        existing = {
            "event_type": "flight",
            "title": "Catania -> Podgorica",
            "start_time": "2026-11-21 22:00",
            "origin_code": "CTA",
            "dest_code": "TGD",
            "flight_number": "W46539",
        }

        self.assertEqual(app.parse_dt("2026-11-21 22:00"), app.datetime(2026, 11, 21, 22, 0))
        self.assertFalse(app.is_matching_event(
            existing,
            app.ParsedEvent(
                event_type="flight",
                title="Catania -> Podgorica",
                start_time="2026-11-22 22:00",
                origin_code="CTA",
                dest_code="TGD",
                flight_number="W46539",
            ),
        ))
        self.assertFalse(app.is_matching_event(
            existing,
            app.ParsedEvent(
                event_type="flight",
                title="Catania -> Podgorica",
                start_time="2026-11-21 22:00",
                origin_code="CTA",
                dest_code="TGD",
                flight_number="W46540",
            ),
        ))
        self.assertFalse(app.is_matching_event(
            existing,
            app.ParsedEvent(
                event_type="flight",
                title="Podgorica -> Catania",
                start_time="2026-11-21 22:00",
                flight_number="W46539",
            ),
        ))

    async def test_same_flight_screens_merge_with_new_values_and_keep_all_attachments(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "events.db"
            with patch.object(app, "DB_PATH", str(db_path)):
                await app.init_db()
                async with app.aiosqlite.connect(db_path) as db:
                    await db.executemany(
                        """
                        INSERT INTO events (
                            chat_id, event_type, title, start_time, location,
                            origin_code, dest_location, dest_code, terminal,
                            carrier, flight_number, notes,
                            source_file_id, source_file_ids_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        [
                            (
                                123, "flight", "Катания -> Подгорица", "2026-11-21 22:00",
                                "Катания", "CTA", "Подгорица", "TGD", "",
                                "Wizz Air Malta", "W46539", "Старое примечание",
                                "old-screen-1", '["old-screen-1"]',
                            ),
                            (
                                123, "flight", "CTA -> TGD", "2026-11-21 22:00",
                                "", "CTA", "", "TGD", "Терминал A",
                                "Wizz Air Malta", "W46539", "",
                                "old-screen-2", '["old-screen-2"]',
                            ),
                        ],
                    )
                    await db.executemany(
                        """
                        INSERT INTO raw_messages (
                            chat_id, message_id, media_group_id, text_content, file_ids_json, created_at
                        ) VALUES (?, ?, '', '', ?, '2026-11-20T00:00:00+00:00')
                        """,
                        [
                            (123, 30, '["old-screen-1"]'),
                            (123, 20, '["old-screen-2"]'),
                            (123, 10, '["new-screen"]'),
                        ],
                    )
                    await db.commit()

                parsed = app.ParsedEvent(
                    event_type="flight",
                    title="CTA (Catania) -> TGD (Podgorica)",
                    start_time="2026-11-21 22:05",
                    location="Аэропорт Катании",
                    origin_code="CTA",
                    dest_location="Подгорица",
                    dest_code="TGD",
                    seat="14C",
                    carrier="Wizz Air Malta",
                    flight_number="W46539",
                    notes="Новое примечание",
                )
                with patch.object(
                    app,
                    "download_telegram_attachments",
                    new=AsyncMock(return_value=[(b"new screenshot", "image/jpeg")]),
                ), patch.object(
                    app, "parse_events_with_gemini", new=AsyncMock(return_value=[parsed])
                ), patch.object(app.bot, "send_message", new=AsyncMock()):
                    await app.process_triggered_message(
                        chat_id=123,
                        reply_to_message_id=456,
                        text_content="",
                        file_ids=["new-screen"],
                        chat_type="private",
                    )

                async with app.aiosqlite.connect(db_path) as db:
                    db.row_factory = app.aiosqlite.Row
                    async with db.execute(
                        "SELECT * FROM events WHERE chat_id = ?",
                        (123,),
                    ) as cursor:
                        events = [dict(row) for row in await cursor.fetchall()]

        self.assertEqual(len(events), 1)
        event = events[0]
        self.assertEqual(event["title"], "CTA (Catania) -> TGD (Podgorica)")
        self.assertEqual(event["start_time"], "2026-11-21 22:05")
        self.assertEqual(event["location"], "Аэропорт Катании")
        self.assertEqual(event["seat"], "14C")
        self.assertEqual(event["terminal"], "Терминал A")
        self.assertEqual(event["notes"], "Новое примечание")
        self.assertEqual(
            app.parse_file_ids(event["source_file_ids_json"], event["source_file_id"]),
            ["new-screen", "old-screen-2", "old-screen-1"],
        )

    async def test_duplicate_parse_keeps_existing_fields_when_new_values_are_empty(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "events.db"
            with patch.object(app, "DB_PATH", str(db_path)):
                await app.init_db()
                async with app.aiosqlite.connect(db_path) as db:
                    await db.execute(
                        """
                        INSERT INTO events (
                            chat_id, event_type, title, start_time, end_time,
                            location, origin_code, dest_location, dest_code,
                            terminal, seat, carrier, flight_number, notes
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            123,
                            "flight",
                            "Madrid -> Lisbon",
                            "2026-07-01 10:00",
                            "2026-07-01 11:30",
                            "Madrid Airport",
                            "MAD",
                            "Lisbon",
                            "LIS",
                            "T2",
                            "12A",
                            "Example Air",
                            "AB123",
                            "Window seat requested",
                        ),
                    )
                    await db.commit()

                parsed = app.ParsedEvent(
                    event_type="flight",
                    title="Madrid -> Lisbon",
                    start_time="2026-07-01 10:00",
                    gate="B7",
                )
                with patch.object(
                    app, "parse_events_with_gemini", new=AsyncMock(return_value=[parsed])
                ), patch.object(app.bot, "send_message", new=AsyncMock()):
                    await app.process_triggered_message(
                        chat_id=123,
                        reply_to_message_id=456,
                        text_content="Flight confirmation",
                        file_ids=[],
                        chat_type="supergroup",
                    )

                async with app.aiosqlite.connect(db_path) as db:
                    db.row_factory = app.aiosqlite.Row
                    async with db.execute(
                        """
                        SELECT location, origin_code, dest_location, dest_code,
                               terminal, seat, carrier, flight_number, notes, gate
                        FROM events WHERE chat_id = ?
                        """,
                        (123,),
                    ) as cursor:
                        event = dict(await cursor.fetchone())

        self.assertEqual(event["location"], "Madrid Airport")
        self.assertEqual(event["origin_code"], "MAD")
        self.assertEqual(event["dest_location"], "Lisbon")
        self.assertEqual(event["dest_code"], "LIS")
        self.assertEqual(event["terminal"], "T2")
        self.assertEqual(event["seat"], "12A")
        self.assertEqual(event["carrier"], "Example Air")
        self.assertEqual(event["flight_number"], "AB123")
        self.assertEqual(event["notes"], "Window seat requested")
        self.assertEqual(event["gate"], "B7")


if __name__ == "__main__":
    unittest.main()