import duckdb
import os
from pathlib import Path
from football_eyes import config

BASE_DIR = Path(__file__).resolve().parent.parent.parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"
SILVER_DIR = BASE_DIR / "data" / "silver"
SILVER_DIR.mkdir(parents=True, exist_ok=True)

def process_lineups(con):

    if not config.LINEUPS_PATH.exists() or not config.CALENDAR_PATH.exists():
        print("[WARN] Faltan lineups o calendario en Bronze; omitiendo lineups_silver.")
        return

    query_lineups = f"""
        COPY (
            SELECT 
                CAST(l.round AS INT) AS round,
                CAST(l.match_id AS BIGINT) AS match_id,
                CAST(l.player_id AS BIGINT) AS player_id,
                CAST(l.player_name AS VARCHAR) AS player_name,
                CAST(l.team_side AS VARCHAR) AS team_side,
                CAST(
                    CASE 
                        WHEN l.team_side = 'home' THEN m.home_team
                        WHEN l.team_side = 'away' THEN m.away_team
                        ELSE 'unknown'
                    END AS VARCHAR
                ) AS team_name,
                CAST(l.position AS VARCHAR) AS position,
                CAST(l.is_starter AS BOOLEAN) AS is_starter,
                CAST(l.minutes_played AS INT) AS minutes_played
            FROM read_parquet('{config.LINEUPS_PATH}') AS l
            INNER JOIN read_parquet('{config.CALENDAR_PATH}') AS m
                ON l.match_id = m.match_id
        ) TO '{config.LINEUPS_SILVER_PATH}' (FORMAT PARQUET);
    """

    con.execute(query_lineups)
    print(f"[INFO] lineups_silver generado en {config.LINEUPS_SILVER_PATH.name}")

def process_shots(con):

    if not any(config.SHOTS_RAW_DIR.glob("*.parquet")):
        print("[WARN] No hay archivos en shots_raw; omitiendo shots_silver.")
        return
    scale_x = config.PITCH_LENGTH_M / 100.0
    scale_y = config.PITCH_WIDTH_M / 100.0

    query_shots = f"""
        COPY (
            SELECT
                CAST(id AS BIGINT) AS shot_id,
                CAST(match_id AS BIGINT) AS match_id,
                CAST(time AS INT) AS minute,
                CAST("player.id" AS BIGINT) AS player_id,
                CAST("player.name" AS VARCHAR) AS player_name,
                CAST("player.position" AS VARCHAR) AS player_position,
                CAST(isHome AS BOOLEAN) AS is_home,

                CAST(shotType AS VARCHAR) AS shot_type,
                CAST(situation AS VARCHAR) AS situation,
                CAST(bodyPart AS VARCHAR) AS body_part,

                -- Normalización métrica UEFA (105x68m)
                ROUND(CAST((100.0 - "playerCoordinates.x") * {scale_x} AS DOUBLE), 3) AS x_m,
                ROUND(CAST("playerCoordinates.y" * {scale_y} AS DOUBLE), 3) AS y_m,

                CAST(COALESCE(xg, 0.0) AS DOUBLE) AS xg,
                CAST(COALESCE(xgot, 0.0) AS DOUBLE) AS xgot

            FROM read_parquet('{config.SHOTS_RAW_DIR}/*.parquet', union_by_name=True)
            WHERE id IS NOT NULL 
              AND (goalType != 'own' OR goalType IS NULL)
        ) TO '{config.SHOTS_SILVER_PATH}' (FORMAT PARQUET);
    """
    con.execute(query_shots)
    print(f"[INFO] shots_silver generado en {config.SHOTS_SILVER_PATH.name}")

def _zone_case_sql(x_col, y_col, prefix):
    """Generates SQL queries for third (1-3) and UEFA lane (1-5) for origin or destination."""
    t1, t2 = config.THIRD_CUTS_M
    l1, l2, l3, l4 = config.LANE_CUTS_UEFA_M
    return f"""
        CASE
            WHEN {x_col} IS NULL THEN NULL
            WHEN {x_col} < {t1} THEN 1
            WHEN {x_col} < {t2} THEN 2
            ELSE 3
        END AS {prefix}_third,
        CASE
            WHEN {y_col} IS NULL THEN NULL
            WHEN {y_col} < {l1} THEN 1
            WHEN {y_col} < {l2} THEN 2
            WHEN {y_col} < {l3} THEN 3
            WHEN {y_col} < {l4} THEN 4
            ELSE 5
        END AS {prefix}_lane
    """


def process_events(con):
    if not any(config.EVENTS_RAW_DIR.glob("*.parquet")):
        print("[WARN] No hay archivos en events_raw; omitiendo events_silver.")
        return

    L = config.PITCH_LENGTH_M
    W = config.PITCH_WIDTH_M
    cols = config.XT_GRID_COLS
    rows = config.XT_GRID_ROWS

    # 1. Matriz de referencia xT (8 filas x 12 columnas)
    con.execute(f"CREATE OR REPLACE TEMP VIEW v_xt_matrix AS SELECT {config.XT_MATRIX} AS mat;")

    # 2. Cruce dimensional con alineaciones y calendario
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW v_raw_enriched AS
        SELECT 
            CAST(c.round AS INT) AS round,
            c.home_team,
            c.away_team,
            l.team_name,
            l.team_side,
            l.player_name,
            l.position,
            e.*
        FROM read_parquet('{config.EVENTS_RAW_DIR}/*.parquet', union_by_name=True) e
        LEFT JOIN read_parquet('{config.LINEUPS_SILVER_PATH}') l
            ON e.match_id = l.match_id AND e.player_id = l.player_id
        LEFT JOIN read_parquet('{config.CALENDAR_PATH}') c
            ON e.match_id = c.match_id;
    """)

    # 3. Proyección física a metros UEFA (105x68m) y asignación de cuadrícula (12x8)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW v_spatial AS
        SELECT 
            *,
            ROUND(("playerCoordinates.x" / 100.0) * {L}, 3) AS x_origen_m,
            ROUND(("playerCoordinates.y" / 100.0) * {W}, 3) AS y_origen_m,
            ROUND(("passEndCoordinates.x" / 100.0) * {L}, 3) AS x_destino_m,
            ROUND(("passEndCoordinates.y" / 100.0) * {W}, 3) AS y_destino_m,

            ROUND((("passEndCoordinates.x" / 100.0) * {L}) - (("playerCoordinates.x" / 100.0) * {L}), 3) AS progression_x_m,
            ROUND(SQRT(
                POW((("passEndCoordinates.x" / 100.0) * {L}) - (("playerCoordinates.x" / 100.0) * {L}), 2) +
                POW((("passEndCoordinates.y" / 100.0) * {W}) - (("playerCoordinates.y" / 100.0) * {W}), 2)
            ), 3) AS distance_m,

            CASE 
                WHEN "playerCoordinates.x" IS NOT NULL 
                THEN LEAST(GREATEST(CAST(FLOOR(("playerCoordinates.x" / 100.0) * {cols}) AS INT), 0), {cols} - 1)
                ELSE NULL 
            END AS xt_zona_x_origen,
            CASE 
                WHEN "playerCoordinates.y" IS NOT NULL 
                THEN LEAST(GREATEST(CAST(FLOOR(("playerCoordinates.y" / 100.0) * {rows}) AS INT), 0), {rows} - 1)
                ELSE NULL 
            END AS xt_zona_y_origen,
            CASE 
                WHEN "passEndCoordinates.x" IS NOT NULL 
                THEN LEAST(GREATEST(CAST(FLOOR(("passEndCoordinates.x" / 100.0) * {cols}) AS INT), 0), {cols} - 1)
                ELSE NULL 
            END AS xt_zona_x_destino,
            CASE 
                WHEN "passEndCoordinates.y" IS NOT NULL 
                THEN LEAST(GREATEST(CAST(FLOOR(("passEndCoordinates.y" / 100.0) * {rows}) AS INT), 0), {rows} - 1)
                ELSE NULL 
            END AS xt_zona_y_destino
        FROM v_raw_enriched;
    """)

    # 4. Asignación de valores base de amenaza territorial (xT origen y destino)
    start_zones_sql = _zone_case_sql("s.x_origen_m", "s.y_origen_m", "start")
    end_zones_sql = _zone_case_sql("s.x_destino_m", "s.y_destino_m", "end")

    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW v_xt_mapped AS
        SELECT 
            s.*,
            {start_zones_sql},
            {end_zones_sql},
            -- Amenaza territorial al arrancar
            CASE 
                WHEN s.xt_zona_x_origen IS NOT NULL AND s.xt_zona_y_origen IS NOT NULL
                THEN COALESCE(m.mat[s.xt_zona_y_origen + 1][s.xt_zona_x_origen + 1], 0.0)
                ELSE 0.0 
            END AS xt_origen,
            -- Amenaza territorial si el rival recupera en ese instante (inversión de coordenadas)
            CASE
                WHEN s.xt_zona_x_origen IS NOT NULL AND s.xt_zona_y_origen IS NOT NULL
                THEN COALESCE(m.mat[{rows} - s.xt_zona_y_origen][{cols} - s.xt_zona_x_origen], 0.0)
                ELSE 0.0
            END AS xt_origen_inverted,
            -- Amenaza territorial al destino
            CASE 
                WHEN s.xt_zona_x_destino IS NOT NULL AND s.xt_zona_y_destino IS NOT NULL
                THEN COALESCE(m.mat[s.xt_zona_y_destino + 1][s.xt_zona_x_destino + 1], 0.0)
                ELSE NULL 
            END AS xt_destino
        FROM v_spatial s
        CROSS JOIN v_xt_matrix m;
    """)

    # 5. Cálculo de métricas analíticas (progreso neto y riesgo de pérdida) y persistencia
    con.execute(f"""
        COPY (
            SELECT
                *,
                CASE
                    WHEN start_third IS NOT NULL AND start_lane IS NOT NULL
                    THEN 'T' || start_third || '_L' || start_lane
                    ELSE NULL
                END AS start_zone_id,
                CASE
                    WHEN end_third IS NOT NULL AND end_lane IS NOT NULL
                    THEN 'T' || end_third || '_L' || end_lane
                    ELSE NULL
                END AS end_zone_id,

                ROUND(
                    CASE
                        WHEN (event_category = 'passes' AND outcome = true AND xt_destino IS NOT NULL)
                          OR (eventActionType = 'ball-carry' AND xt_destino IS NOT NULL)
                        THEN GREATEST(0.0, xt_destino - xt_origen)
                        ELSE 0.0
                    END, 5
                ) AS xt_delta,

                -- Coste de oportunidad ofensivo al perder el balón
                ROUND(
                    CASE
                        WHEN (event_category = 'passes' AND COALESCE(outcome, false) = false)
                          OR (eventActionType = 'dribble' AND COALESCE(outcome, false) = false)
                        THEN xt_origen
                        ELSE 0.0
                    END, 5
                ) AS xt_lost_opportunity,

                -- Riesgo defensivo de transición concedido al rival (ejes invertidos)
                ROUND(
                    CASE
                        WHEN (event_category = 'passes' AND COALESCE(outcome, false) = false)
                          OR (eventActionType = 'dribble' AND COALESCE(outcome, false) = false)
                        THEN xt_origen_inverted
                        ELSE 0.0
                    END, 5
                ) AS xt_transition_risk
            FROM v_xt_mapped
        ) TO '{config.EVENTS_SILVER_PATH}' (FORMAT PARQUET);
    """)
    print(f"[INFO] events_silver generado en {config.EVENTS_SILVER_PATH.name}")

def run(con: duckdb.DuckDBPyConnection) -> None:
    config.SILVER_DIR.mkdir(parents=True, exist_ok=True)
    process_lineups(con)
    process_shots(con)
    process_events(con)


def main() -> None:
    con = duckdb.connect()
    try:
        run(con)
    finally:
        con.close()

if __name__ == "__main__":
    main()