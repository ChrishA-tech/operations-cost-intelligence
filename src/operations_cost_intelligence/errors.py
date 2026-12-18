class SourceError(RuntimeError):
    """Raised when a live source fails or drifts. No fallback data is used."""

class QualityGateError(RuntimeError):
    """Raised when data quality gates fail."""
