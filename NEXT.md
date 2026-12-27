# NEXT — football_eyes

## Estado actual (cierre 27 dic 2026)
- WSL2 configurado en la torre y `pandas` añadido con `uv`.
- Creados `config.py`, `exceptions.py` y `SofascoreClient.py` (rotación de perfil + backoff 60s/180s + abort limpio).
- `bronze.py` blindado y descargando jornadas pendientes (con datos móviles tras 403 en IP local).
- Objetivo del sprint (27–31 dic): sistema listo + dossier pre-partido Sporting Hasselt vs. Francs Borains (23 ene).

## Siguiente micro-acción (MAÑANA — Lun 28 dic, mañana)
1. Comprobar que `bronze.py` terminó de bajar hasta la jornada 16 (si faltan archivos, relanzarlo).
2. Añadir a `config.py` las constantes geométricas (105x68, umbral 9.14m, matriz xT 12x8 y cortes UEFA 3x5: `0, 13.84, 24.84, 43.16, 54.16, 68.0`).
3. Refactorizar `silver.py`: conectar a `config.py` (`events_raw`/`shots_raw`), invertir ejes en `xt_turnover_risk` y añadir `start_zone_id`/`end_zone_id`.

## Pendiente en cola (Fase 1.5 y Motores)
- [ ] `gold.py`: filtrar `minutes_played > 0` (erradicar NaNs), arreglar `pct_decision_making` y unificar `GROUPING SETS`.
- [ ] Orquestador CLI en `__init__.py` + `validator.py` (calidad automática).
- [ ] `SpatialTopologyEngine` (matriz de flujo 15 zonas + pérdidas críticas) sobre Hasselt y Francs Borains.
- [ ] `MatchAnalysisEngine` orientado a vídeo + dossier PDF pre-partido + `README.md`.
- [ ] Limpieza final de estilo/comentarios (*deslopificación*).
