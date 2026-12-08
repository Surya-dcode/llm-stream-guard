"""Stream LLM text to a browser without ever saving an error as the answer."""

from .errors import UpstreamError
from .fake import SCENARIOS, FailurePlan, FakeProvider
from .guard import GuardConfig, guarded_stream
from .provider import CompletionRequest, Finish, Provider, TextDelta

__all__ = [
    "SCENARIOS",
    "CompletionRequest",
    "FailurePlan",
    "FakeProvider",
    "Finish",
    "GuardConfig",
    "Provider",
    "TextDelta",
    "UpstreamError",
    "guarded_stream",
]

__version__ = "0.1.0"
