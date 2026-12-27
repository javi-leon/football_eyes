import random
import time
from football_eyes.exceptions import RateLimitAbortError
from curl_cffi import requests
from football_eyes import config


class SofascoreClient:
    def __init__(self) -> None:
        self.profile_idx = 0
        self.session = self._create_session()

    def _create_session(self) -> requests.Session:
        profile = config.IMPERSONATE_PROFILES[self.profile_idx]
        return requests.Session(impersonate=profile, timeout=config.HTTP_TIMEOUT)

    def _rotate_session(self) -> None:
        # Cerramos la sesión bloqueada y pasamos al siguiente perfil en círculo (%)
        self.session.close()
        self.profile_idx = (self.profile_idx + 1) % len(config.IMPERSONATE_PROFILES)
        self.session = self._create_session()

    def close(self) -> None:
        self.session.close()

    def fetch_json(self, url: str) -> tuple[int, dict | None]:
        """Devuelve (status_code, json_dict | None). Aborta si persiste el 403/429."""
        max_retries = len(config.RETRY_BACKOFF_SECONDS)
        attempt = 0

        while True:
            try:
                response = self.session.get(url)
            except Exception as exc:
                # Error de red puntual o timeout: 1 reintento corto
                print(f"[WARN] Error de red en {url}: {exc}. Reintento en 10s...")
                time.sleep(10)
                try:
                    response = self.session.get(url)
                except Exception as exc2:
                    print(f"[ERROR] Fallo definitivo en {url}: {exc2}")
                    return 0, None

            if response.status_code == 200:
                return 200, response.json()

            if response.status_code == 404:
                return 404, None

            if response.status_code in (403, 429):
                if attempt >= max_retries:
                    raise RateLimitAbortError(
                        f"HTTP {response.status_code} persistente tras {max_retries} reintentos en {url}"
                    )

                wait_s = config.RETRY_BACKOFF_SECONDS[attempt] + random.uniform(0, 15)
                attempt += 1
                print(
                    f"[WARN] HTTP {response.status_code}. Esperando {wait_s:.1f}s "
                    f"(reintento {attempt}/{max_retries}) y rotando navegador..."
                )
                time.sleep(wait_s)
                self._rotate_session()
                continue  # Vuelve al inicio del while con la MISMA url

            print(f"[ERROR] HTTP inesperado {response.status_code} en {url}")
            return response.status_code, None
