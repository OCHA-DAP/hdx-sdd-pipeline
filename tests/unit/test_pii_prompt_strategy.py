"""Unit tests for SpreadsheetPromptStrategy: prompt rules from Google Sheets with a Redis backup (FR-SDD-073/074)."""

from unittest.mock import MagicMock, patch

import pytest
from gspread.exceptions import WorksheetNotFound

from src.domain.exceptions import ExternalServiceError
from src.infrastructure.external.pii_prompt_strategy import BACKUP_TTL_SECONDS, SpreadsheetPromptStrategy

SHEET_URL = 'https://docs.google.com/spreadsheets/d/sheet123/edit'
HEADER = ['section_id', 'enabled', 'category', 'content']
DETECTION_ROWS = [HEADER, ['10', 'TRUE', 'DATE_OF_BIRTH', 'Date rule'], ['1', 'TRUE', 'entities', 'PERSON_NAME']]


@pytest.fixture
def prompt_sheet_rows():
    """Override the autouse rows from conftest: these tests control the sheet rows themselves."""
    return None


def _strategy(worksheet_name, rows, store=None):
    strategy = SpreadsheetPromptStrategy(worksheet_name=worksheet_name, spreadsheet_url=SHEET_URL, store=store)
    strategy.load_rows = MagicMock(return_value=rows)
    return strategy


def test_load_rules_keeps_enabled_rows_in_section_id_order():
    rows = [
        HEADER,
        ['20', 'TRUE', 'rule', 'Second'],
        ['3', 'FALSE', 'rule', 'Disabled'],
        ['10', 'TRUE', 'rule', 'First'],
    ]

    rules = _strategy('readme', rows).load_rules()

    assert [rule['content'] for rule in rules] == ['First', 'Second']


@pytest.mark.parametrize(
    'worksheet_name, rows',
    [
        ('readme', [['section_id', 'enabled', 'content'], ['10', 'TRUE', 'Rule']]),  # no category column
        ('readme', [HEADER, ['10', 'FALSE', 'rule', 'Rule']]),  # no enabled row
        ('personal_data_detection', [HEADER, ['10', 'TRUE', 'Sample Confirmation', 'Rule']]),  # no entities row
        ('personal_data_reflection', [HEADER, ['10', 'TRUE', 'Audit', 'Rule']]),  # no Definition row
    ],
)
def test_invalid_worksheet_without_backup_raises(worksheet_name, rows):
    with pytest.raises(ExternalServiceError):
        _strategy(worksheet_name, rows).load_rules()


def test_load_rules_reads_sheet_once_and_saves_backup():
    store = MagicMock()
    strategy = _strategy('personal_data_detection', DETECTION_ROWS, store)

    rules = strategy.load_rules()

    assert strategy.load_rules() is rules
    strategy.load_rows.assert_called_once()
    store.get_object.assert_not_called()
    store.set_object.assert_called_once_with(
        'prompt_cache_personal_data_detection_rules:sheet123', rules, expire_in_seconds=BACKUP_TTL_SECONDS
    )
    assert rules[0]['category'] == 'entities'


def test_load_rules_uses_backup_when_sheet_unavailable():
    backup = [{'section_id': '1', 'category': 'entities', 'content': 'PERSON_NAME'}]
    store = MagicMock()
    store.get_object.return_value = backup

    rules = _strategy('personal_data_detection', None, store).load_rules()

    assert rules == backup
    store.get_object.assert_called_once_with('prompt_cache_personal_data_detection_rules:sheet123')
    store.set_object.assert_not_called()


def test_load_rules_without_sheet_or_backup_raises():
    store = MagicMock()
    store.get_object.return_value = None

    with pytest.raises(ExternalServiceError, match='readme'):
        _strategy('readme', None, store).load_rules()


def test_fetch_finds_tab_whose_name_starts_with_the_truncated_name():
    tab = MagicMock()
    tab.title = 'non_personal_data_classification'
    tab.get_all_values.return_value = [HEADER, ['10', 'TRUE', 'Data Granularity', 'Raw Data']]
    spreadsheet = MagicMock()
    spreadsheet.worksheet.side_effect = WorksheetNotFound('non_personal_data_classificatio')
    spreadsheet.worksheets.return_value = [tab]
    client = MagicMock()
    client.open_by_url.return_value = spreadsheet

    strategy = SpreadsheetPromptStrategy(worksheet_name='non_personal_data_classificatio', spreadsheet_url=SHEET_URL)
    with patch('src.infrastructure.external.google_sheets_client.get_gsheets', return_value=client):
        rules = strategy.load_rules()

    client.open_by_url.assert_called_once_with(SHEET_URL)
    assert [rule['content'] for rule in rules] == ['Raw Data']
