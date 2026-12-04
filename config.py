import json
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
CHANNELS_PATH = Path(os.getenv("CHANNELS_PATH", "channels.json"))
CHANNELS = json.loads(CHANNELS_PATH.read_text(encoding="utf-8"))
if not isinstance(CHANNELS, list) or not all(
    isinstance(channel, str) and channel.strip() for channel in CHANNELS
):
    raise ValueError("channels.json must contain a list of nonempty channel names")
CHANNELS = list(dict.fromkeys(channel.strip() for channel in CHANNELS))
