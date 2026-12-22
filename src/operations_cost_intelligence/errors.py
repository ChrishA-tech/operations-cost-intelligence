class SourceError(RuntimeError):
    """Raised when a live source fails or drifts. No fallback data is used."""

class QualityGateError(RuntimeError):
    """Raised when data quality gates fail."""

class PowerBIError(RuntimeError):
    """Raised when Power BI model inputs are missing or drift. No fallback."""

class AnalysisError(RuntimeError):
    """Raised when a PySpark-style DataFrame plan cannot be resolved.

    Examples: unknown column, duplicate output name, aggregate used in
    select, or incomparable types in a comparison. Raised at action time
    (collect, count, show), because transformations are lazy.
    """
