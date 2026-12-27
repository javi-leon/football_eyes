class RateLimitAbortError(Exception):
    """Se lanza cuando la API mantiene el bloqueo tras agotar los reintentos."""
    def __init__(self, message: str) -> None:
        super().__init__(message)