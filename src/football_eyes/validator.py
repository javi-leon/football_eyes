import duckdb
from football_eyes import config


def validate_minutes_conservation(con: duckdb.DuckDBPyConnection) -> None:
    """Comprueba que ningún JOIN haya duplicado o perdido minutos entre Silver y Gold."""
    silver_min = con.execute(
        f"SELECT COALESCE(SUM(minutes_played), 0) FROM read_parquet('{config.LINEUPS_SILVER_PATH}')"
    ).fetchone()[0]

    gold_min = con.execute(
        f"""
        SELECT COALESCE(SUM(total_minutes), 0)
        FROM read_parquet('{config.MASTER_PLAYER_GOLD_PATH}')
        WHERE position = 'TOTAL'
        """
    ).fetchone()[0]

    assert silver_min == gold_min, (
        f"Fallo de conservación de minutos: Silver={silver_min} vs Gold(TOTAL)={gold_min}"
    )
    print(f"[PASS] Conservación de minutos exacta: {int(gold_min)} min.")


def validate_spatial_bounds(con: duckdb.DuckDBPyConnection) -> None:
    """Comprueba que el 100% de las coordenadas proyectadas caen dentro del campo UEFA."""
    L = config.PITCH_LENGTH_M
    W = config.PITCH_WIDTH_M

    out_of_bounds = con.execute(
        f"""
        SELECT COUNT(*)
        FROM read_parquet('{config.EVENTS_SILVER_PATH}')
        WHERE (x_origen_m IS NOT NULL AND (x_origen_m < 0 OR x_origen_m > {L}))
           OR (y_origen_m IS NOT NULL AND (y_origen_m < 0 OR y_origen_m > {W}))
           OR (x_destino_m IS NOT NULL AND (x_destino_m < 0 OR x_destino_m > {L}))
           OR (y_destino_m IS NOT NULL AND (y_destino_m < 0 OR y_destino_m > {W}))
        """
    ).fetchone()[0]

    assert out_of_bounds == 0, f"Hay {out_of_bounds} eventos con coordenadas fuera de [0,{L}]x[0,{W}]"
    print(f"[PASS] Invariante espacial UEFA ({L}x{W}m): 0 coordenadas fuera de rango.")


def validate_no_nans_in_gold(con: duckdb.DuckDBPyConnection) -> None:
    """Garantiza cero NULL/NaN en métricas clave antes de alimentar los motores."""
    cols = [
        "total_minutes",
        "xt_p90",
        "xt_transition_risk_p90",
        "xt_lost_opportunity_p90",
        "risk_reward_ratio",
        "pass_accuracy_pct",
    ]
    checks = " OR ".join(f"({c} IS NULL OR isnan({c}::DOUBLE))" for c in cols)

    bad_rows = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{config.MASTER_PLAYER_GOLD_PATH}') WHERE {checks}"
    ).fetchone()[0]

    assert bad_rows == 0, f"Hay {bad_rows} filas con NULL/NaN en master_player_gold."
    print("[PASS] Cero NULL/NaN en métricas clave de master_player_gold.")


def report_coverage(con: duckdb.DuckDBPyConnection) -> None:
    """Informa de cuántos partidos de lineups tienen ya eventos y tiros descargados."""
    n_lineups = con.execute(
        f"SELECT COUNT(DISTINCT match_id) FROM read_parquet('{config.LINEUPS_SILVER_PATH}')"
    ).fetchone()[0]
    n_events = con.execute(
        f"SELECT COUNT(DISTINCT match_id) FROM read_parquet('{config.EVENTS_SILVER_PATH}')"
    ).fetchone()[0]

    if config.SHOTS_SILVER_PATH.exists():
        n_shots = con.execute(
            f"SELECT COUNT(DISTINCT match_id) FROM read_parquet('{config.SHOTS_SILVER_PATH}')"
        ).fetchone()[0]
    else:
        n_shots = 0

    print(
        f"[COVERAGE] Partidos en Silver -> Lineups: {n_lineups} | Events: {n_events} | Shots: {n_shots}"
    )
    if n_events < n_lineups or n_shots < n_lineups:
        print(
            "[WARN] Cobertura incompleta: algunos partidos de lineups aún no tienen events/shots "
            "(los P90 definitivos requieren completar bronze.py)."
        )


def run(con: duckdb.DuckDBPyConnection) -> None:
    print("[INFO] Ejecutando controles de calidad (validator)...")
    validate_minutes_conservation(con)
    validate_spatial_bounds(con)
    validate_no_nans_in_gold(con)
    report_coverage(con)
    print("[INFO] Todos los controles de calidad superados.")
