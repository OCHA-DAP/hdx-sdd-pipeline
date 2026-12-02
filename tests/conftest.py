"""Pytest configuration and fixtures."""

import pytest
import sys
from pathlib import Path

# Add src to path for imports
src_path = Path(__file__).parent.parent / 'src'
sys.path.insert(0, str(src_path))


PROMPT_SHEET_HEADER = ['section_id', 'enabled', 'category', 'content']
NON_PII_ROWS = [
    ['10', 'TRUE', 'Administrative Levels Guidelines', 'Admin Level 2 (Second Subdivision): Districts or cities.'],
    ['20', 'TRUE', 'Data Granularity', 'Household or Individual Data: Personally identifiable data.'],
    ['30', 'TRUE', 'Specific Guidance for Classification', '3W/4W/5W tables are not contact lists.'],
]
# A few rows per tab of the "Prompts SDD dev" Google Sheet (FR-SDD-073)
PROMPT_SHEET_ROWS = {
    'personal_data_detection': [
        ['1', 'TRUE', 'entities', 'PERSON_NAME, EMAIL_ADDRESS, PHONE_NUMBER'],
        ['10', 'TRUE', 'DATE_OF_BIRTH', 'A date is None UNLESS it is a date of birth of a person.'],
    ],
    'personal_data_reflection': [
        ['1', 'TRUE', 'Definition', 'NON_SENSITIVE if it cannot reasonably be used to identify individuals.'],
        ['10', 'TRUE', 'Organization Email Audit', 'Organization email addresses are not personal data.'],
    ],
    'non_personal_data_classificatio': NON_PII_ROWS,
    'non_personal_data_default_class': NON_PII_ROWS,
    'readme': [['10', 'TRUE', 'Definition', 'Personal Data includes full names and personal email addresses.']],
}


@pytest.fixture(autouse=True)
def prompt_sheet_rows(monkeypatch):
    """Serve PROMPT_SHEET_ROWS instead of the real Google Sheet."""
    from src.infrastructure.external.pii_prompt_strategy import SpreadsheetPromptStrategy

    monkeypatch.setattr(
        SpreadsheetPromptStrategy,
        '_fetch_from_google_sheets',
        lambda self: [PROMPT_SHEET_HEADER] + PROMPT_SHEET_ROWS[self.worksheet_name],
    )


@pytest.fixture
def sample_column_data():
    """Sample column data for testing."""
    return {
        'column_name': 'email',
        'sample_values': ['test@example.com', 'user@test.com', 'admin@company.org'],
        'pii': {'entity_type': 'EMAIL_ADDRESS', 'sensitive': True},
    }


@pytest.fixture
def sample_sheet_report_data():
    """Sample sheet report data for testing."""
    return {
        'resource_id': 'test-resource-123',
        'file_name': 'test_data.csv',
        'file_url': 'https://example.com/test_data.csv',
        'sheet_name': 'Sheet1',
        'processing_timestamp': '2024-01-15 10:30:00',
        'processing_success': True,
        'n_records': 100,
        'n_columns': 5,
        'completion_tokens': 150,
        'prompt_tokens': 500,
        'personal_data_sensitive': True,
        'non_personal_data_sensitive': False,
        'columns': [
            {
                'column_name': 'email',
                'sample_values': ['test@example.com'],
                'pii': {'entity_type': 'EMAIL_ADDRESS', 'sensitive': True},
            },
            {
                'column_name': 'name',
                'sample_values': ['John Doe'],
                'pii': {'entity_type': 'PERSON_NAME', 'sensitive': True},
            },
        ],
        'non_pii': {'sensitivity': 'NON_SENSITIVE', 'explanation': 'No sensitive non-PII data detected'},
    }


@pytest.fixture
def azure_config():
    """Azure OpenAI configuration for integration tests."""
    import os
    from dotenv import load_dotenv

    load_dotenv()

    return {
        'model_name': 'gpt-4.1-nano',
        'azure_endpoint': os.getenv('AZURE_OPENAI_ENDPOINT', ''),
        'api_key': os.getenv('AZURE_OPENAI_API_KEY', ''),
        'api_version': '2024-02-15-preview',
    }
