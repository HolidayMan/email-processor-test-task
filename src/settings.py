from pydantic_settings import BaseSettings


class AppSettings(BaseSettings):
    OPENAI_API_KEY: str
    CLASSIFICATION_MODEL: str = "gpt-5.4-nano"
    SUMMARY_MODEL: str = "gpt-5.4-mini"

settings = AppSettings(_env_file=".env")
