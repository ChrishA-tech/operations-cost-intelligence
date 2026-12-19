class SourceError(RuntimeError):
    """Raised when a live source fails or drifts. No fallback data is used."""

class QualityGateError(RuntimeError):
    """Raised when data quality gates fail."""

class PowerBIError(RuntimeError):
    """Raised when Power BI model inputs are missing or drift. No fallback."""
