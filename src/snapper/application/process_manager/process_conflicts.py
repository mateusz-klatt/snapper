"""Domain conflicts for process configuration and runtime mutations."""


class ProcessConfigVersionConflictError(RuntimeError):
    """Raised when a process Setting changed after authorization."""

    def __init__(self, process_name: str) -> None:
        """Store the process name without exposing internal version identity."""
        self.process_name = process_name
        super().__init__(f"Process '{process_name}' configuration changed; refresh and retry")


class ProcessRunVersionConflictError(RuntimeError):
    """Raised when an authorized active run was replaced before its mutation."""

    def __init__(self, process_name: str) -> None:
        """Store the process name without exposing the superseded run identity."""
        self.process_name = process_name
        super().__init__(f"Process '{process_name}' active run changed; refresh and retry")
