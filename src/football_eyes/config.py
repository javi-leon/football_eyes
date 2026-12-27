from pathlib import Path
BASE_DIR = Path(__file__).resolve().parent.parent.parent
DATA_DIR = BASE_DIR / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
EVENTS_RAW_DIR = BRONZE_DIR / "events_raw"
SHOTS_RAW_DIR = BRONZE_DIR / "shots_raw"
CALENDAR_PATH = BRONZE_DIR / "calendario_challenger.parquet"
LINEUPS_PATH = BRONZE_DIR / "lineups.parquet"
LEAGUE_ID = 9
SEASON_ID = 96912
SOFASCORE_BASE_URL = "https://www.sofascore.com/api/v1"
HTTP_TIMEOUT = 15
IMPERSONATE_PROFILES = ("chrome", "safari", "firefox", "safari_ios")
RETRY_BACKOFF_SECONDS = (60, 180)
REQUEST_SLEEP_RANGE = (1.5, 3)