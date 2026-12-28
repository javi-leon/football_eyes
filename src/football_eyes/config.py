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

# Rutas Silver y Gold
LINEUPS_SILVER_PATH = SILVER_DIR / "lineups_silver.parquet"
SHOTS_SILVER_PATH = SILVER_DIR / "shots_silver.parquet"
EVENTS_SILVER_PATH = SILVER_DIR / "events_silver.parquet"

PLAYER_MATCH_GOLD_PATH = GOLD_DIR / "player_match_gold.parquet"
TEAM_MATCH_GOLD_PATH = GOLD_DIR / "team_match_gold.parquet"
MASTER_PLAYER_GOLD_PATH = GOLD_DIR / "master_player_gold.parquet"
SCOUTING_PERCENTILES_GOLD_PATH = GOLD_DIR / "scouting_percentiles_gold.parquet"

# Geometría UEFA y reglas de dominio
PITCH_LENGTH_M = 105.0
PITCH_WIDTH_M = 68.0
PROGRESSIVE_PASS_MIN_M = 9.14

# Cortes de 3 tercios longitudinales (en metros sobre 105m)
THIRD_CUTS_M = (35.0, 70.0)

# Cortes UEFA de 5 carriles transversales (alineados con área grande y pequeña sobre 68m)
# L1: Banda Izq | L2: Half-Space Izq | L3: Central | L4: Half-Space Der | L5: Banda Der
LANE_CUTS_UEFA_M = (13.84, 24.84, 43.16, 54.16)

# Matriz xT de Karun Singh (8 filas x 12 columnas)
XT_GRID_COLS = 12
XT_GRID_ROWS = 8
XT_MATRIX = [
    [0.00638, 0.00779, 0.00844, 0.00927, 0.01126, 0.01248, 0.01473, 0.01853, 0.02412, 0.02755, 0.03467, 0.03792],
    [0.00739, 0.00896, 0.00977, 0.01070, 0.01275, 0.01400, 0.01683, 0.02122, 0.02756, 0.03178, 0.05812, 0.04617],
    [0.00846, 0.01022, 0.01115, 0.01214, 0.01423, 0.01549, 0.01852, 0.02412, 0.03046, 0.03608, 0.09139, 0.06388],
    [0.00958, 0.01132, 0.01228, 0.01322, 0.01511, 0.01633, 0.01948, 0.02534, 0.03185, 0.03819, 0.11186, 0.07436],
    [0.00958, 0.01132, 0.01228, 0.01322, 0.01511, 0.01633, 0.01948, 0.02534, 0.03185, 0.03819, 0.11186, 0.07436],
    [0.00846, 0.01022, 0.01115, 0.01214, 0.01423, 0.01549, 0.01852, 0.02412, 0.03046, 0.03608, 0.09139, 0.06388],
    [0.00739, 0.00896, 0.00977, 0.01070, 0.01275, 0.01400, 0.01683, 0.02122, 0.02756, 0.03178, 0.05812, 0.04617],
    [0.00638, 0.00779, 0.00844, 0.00927, 0.01126, 0.01248, 0.01473, 0.01853, 0.02412, 0.02755, 0.03467, 0.03792],
]


# --- Reglas de muestra y estabilidad (Gold) ---
MIN_MINUTES_FLOOR = 90
MIN_MINUTES_PCT_OF_MAX = 0.30          # 30% del máximo de minutos jugados en la liga
REPRESENTATIVE_ROLE_MIN_MINUTES = 90   # Mínimo en una posición concreta para considerarla representativa
RISK_REWARD_SMOOTHING = 0.01           # Evita división por cero cuando un jugador tiene 0 pérdidas

EVENT_COVERAGE_MIN_RATIO = 0.85        # % mínimo de jugadores activos con eventos para dar un partido por completo