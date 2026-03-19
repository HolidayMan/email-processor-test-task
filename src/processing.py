"""LangGraph-based email processing."""

from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph

from src.llm import LLMClient
from src.models import AIProcessingResult, EmailMessage, EmailProcessingState
from src.storage import BlobStorage


class EmailProcessor:
    """Process emails through blob loading and LLM analysis."""

    def __init__(self, blob_storage: BlobStorage, llm_client: LLMClient) -> None:
        """Initialize the processor and compile the graph."""
        self._blob_storage = blob_storage
        self._llm_client = llm_client
        self._graph = self._build_graph()

    def _build_graph(self) -> CompiledStateGraph:
        """Compile the LangGraph workflow."""
        builder = StateGraph(EmailProcessingState)
        builder.add_node("load_body", self._load_body)
        builder.add_node("analyze_email", self._analyze_email)
        builder.add_edge(START, "load_body")
        builder.add_edge("load_body", "analyze_email")
        builder.add_edge("analyze_email", END)
        return builder.compile()

    def _load_body(self, state: EmailProcessingState) -> dict[str, str]:
        """Load email body text from blob storage."""
        return {"body": self._blob_storage.read_text(state.body_path)}

    def _analyze_email(self, state: EmailProcessingState) -> dict[str, AIProcessingResult]:
        """Call the LLM for classification and summary."""
        if state.body is None:
            raise ValueError("Email body must be loaded before analysis.")

        email = EmailMessage(
            recipients=state.recipients,
            subject=state.subject,
            body_path=state.body_path,
        )
        return {"result": self._llm_client.analyze_email(email, state.body)}

    def process(self, email: EmailMessage) -> AIProcessingResult:
        """Run the LangGraph workflow for one email."""
        final_state = self._graph.invoke(
            EmailProcessingState(
                recipients=email.recipients,
                subject=email.subject,
                body_path=email.body_path,
            )
        )
        return AIProcessingResult.model_validate(final_state["result"])
