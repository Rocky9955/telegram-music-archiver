"""The server has no bots of its own, so the tests bring theirs."""
import os

os.environ.update(BOT_BACKUP="@my_backup_bot", BOT_ALAC="@my_apple_bot", BOT_LOSSLESS="@my_lossless_bot")
