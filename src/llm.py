"""LLM client abstractions."""

from abc import ABC, abstractmethod

from openai import OpenAI

from src.enums import ClassificationLabel, LLMProvider
from src.models import AIProcessingResult, EmailMessage
from src.settings import AppSettings


CLASSIFICATION_BULLETS = "\n".join(f"- {label.value}" for label in ClassificationLabel)
SYSTEM_PROMPT = f"""You process incoming emails for downstream systems.
Classify each email into exactly one of these labels:
{CLASSIFICATION_BULLETS}

Also produce a short 1-3 sentence summary.
Return only structured data that matches the provided schema."""


class LLMClient(ABC):
    """Provider-agnostic email analysis client."""

    @abstractmethod
    def analyze_email(self, email: EmailMessage, body: str) -> AIProcessingResult:
        """Analyze the email and return a validated result."""


class OpenAILLMClient(LLMClient):
    """OpenAI-backed email analysis client."""

    def __init__(
            self,
            api_key: str,
            model: str,
            timeout_seconds: float,
            base_url: str | None = None,
    ) -> None:
        """Initialize the OpenAI client."""
        self._client = OpenAI(
            api_key=api_key,
            base_url=base_url,
            timeout=timeout_seconds,
        )
        self._model = model

    def analyze_email(self, email: EmailMessage, body: str) -> AIProcessingResult:
        """Analyze the email with OpenAI structured output."""
        response = self._client.responses.parse(
            model=self._model,
            instructions=SYSTEM_PROMPT,
            input=(
                f"Recipients: {', '.join(email.recipients)}\n"
                f"Subject: {email.subject}\n"
                f"Body:\n{body}"
            ),
            text_format=AIProcessingResult,
            temperature=0.2,
        )
        if response.output_parsed is None:
            raise ValueError("OpenAI returned an empty parsed response.")
        return AIProcessingResult.model_validate(response.output_parsed)


def build_llm_client(settings: AppSettings) -> LLMClient:
    """Build the configured LLM client."""
    if settings.LLM_PROVIDER is not LLMProvider.OPENAI:
        raise ValueError(f"Unsupported LLM provider: {settings.LLM_PROVIDER}")

    return OpenAILLMClient(
        api_key=settings.OPENAI_API_KEY,
        model=settings.OPENAI_MODEL,
        timeout_seconds=settings.OPENAI_TIMEOUT_SECONDS,
        base_url=settings.resolved_openai_base_url,
    )
