import os
import unittest
from unittest.mock import patch

os.environ.setdefault("BOT_TOKEN", "123456:TestTokenForUnitTests")
os.environ.setdefault("GEMINI_API_KEY", "test-api-key")

import app


class MiniAppLinkTests(unittest.TestCase):
    def test_group_link_preserves_the_full_chat_id(self):
        with patch.object(app, "BOT_USERNAME", "test_bot"), patch.object(
            app, "MINI_APP_SHORT_NAME", "trip"
        ):
            for chat_id in (-538484310, -100538484310):
                with self.subTest(chat_id=chat_id):
                    keyboard = app.make_open_app_kb("supergroup", chat_id)

                    button = keyboard.inline_keyboard[0][0]
                    self.assertEqual(
                        button.url,
                        f"https://t.me/test_bot/trip?startapp=c_{chat_id}",
                    )


if __name__ == "__main__":
    unittest.main()