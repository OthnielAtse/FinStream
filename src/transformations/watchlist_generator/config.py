from dataclasses import dataclass


@dataclass(frozen=True)
class GeneratorConfig:
    """Configuration for the watchlist event generator."""

    environment: str
    catalog: str | None = None
    interval_seconds: float = 5.0
    random_seed: int = 42

    def __post_init__(self) -> None:
        if self.environment not in {"local", "databricks"}:
            raise ValueError(f"Unsupported environment: {self.environment}")

        if self.environment == "databricks":
            if not self.catalog or not self.catalog.strip():
                raise ValueError("A catalog must be provided for Databricks.")

        if self.interval_seconds <= 0:
            raise ValueError("The generation interval must be positive.")

        if not isinstance(self.random_seed, int):
            raise ValueError("The random seed must be an integer.")
