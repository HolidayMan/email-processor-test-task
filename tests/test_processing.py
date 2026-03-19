"""Unit tests for the LangGraph processor."""

import pytest

from src.enums import ClassificationLabel
from src.llm import LLMClient
from src.models import AIProcessingResult, EmailMessage
from src.processing import EmailProcessor
from src.storage import LocalBlobStorage


class StubLLMClient(LLMClient):
    """Simple LLM stub for tests."""

    def __init__(self) -> None:
        """Initialize captured values."""
        self.last_email: EmailMessage | None = None
        self.last_body: str | None = None

    def analyze_email(self, email: EmailMessage, body: str) -> AIProcessingResult:
        """Return a deterministic result."""
        self.last_email = email
        self.last_body = body
        return AIProcessingResult(classification=ClassificationLabel.IMPORTANT, summary="Short summary.")


@pytest.mark.unit
def test_email_processor_runs_langgraph_pipeline(tmp_path) -> None:
    """Processor should load the body and call the LLM."""
    blobs_root = tmp_path / "blobs"
    email_dir = blobs_root / "emails"
    email_dir.mkdir(parents=True)
    (email_dir / "body.txt").write_text("This is the email body.", encoding="utf-8")

    llm_client = StubLLMClient()
    processor = EmailProcessor(
        blob_storage=LocalBlobStorage(blobs_root),
        llm_client=llm_client,
    )

    result = processor.process(
        EmailMessage(
            recipients=["user@example.com"],
            subject="Hello",
            body_path="emails/body.txt",
        )
    )

    assert result.classification is ClassificationLabel.IMPORTANT
    assert result.summary == "Short summary."
    assert llm_client.last_email is not None
    assert llm_client.last_email.subject == "Hello"
    assert llm_client.last_body == "This is the email body."
