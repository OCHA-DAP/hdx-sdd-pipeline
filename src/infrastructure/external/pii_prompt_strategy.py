"""Strategy for loading prompt rules from Google Sheets, with a Redis backup copy (FR-SDD-073, FR-SDD-074)."""

import logging
import re
from typing import Dict, Any, List, Optional, Tuple
from config.config import get_config
from src.domain.exceptions import ExternalServiceError

logger = logging.getLogger(__name__)

REQUIRED_COLUMNS = ('section_id', 'enabled', 'category', 'content')

# Without these categories a core block of the prompt would render empty.
REQUIRED_CATEGORIES: Dict[str, str] = {
    'personal_data_detection': 'entities',
    'personal_data_reflection': 'Definition',
}

# The Redis store always sets an expiry, so the backup copy is kept for 30 days.
BACKUP_TTL_SECONDS = 30 * 24 * 60 * 60


def _parse_section_id(val: Any) -> Tuple[int, Any]:
    if val is None:
        return (2, '')
    s = str(val).strip()
    try:
        return (0, int(s))
    except ValueError:
        try:
            return (0, float(s))
        except ValueError:
            return (1, s)


def _spreadsheet_id(url: str) -> str:
    match = re.search(r'/spreadsheets/d/([A-Za-z0-9_-]+)', url or '')
    return match.group(1) if match else (url or '')


class SpreadsheetPromptStrategy:
    """
    Unified strategy to retrieve prompt rules from Google Sheets, with a Redis backup copy.

    Reads the worksheet named (or starting with) `worksheet_name`, filters out rows where `enabled` is False,
    and sorts strictly by `section_id`. The rules are read once and kept in memory for the life of the worker;
    each successful read also saves a backup copy in Redis, used when a later read fails (FR-SDD-074).
    """

    def __init__(
        self,
        worksheet_name: str,
        spreadsheet_url: Optional[str] = None,
        store: Optional[Any] = None,
        cache_key: Optional[str] = None,
    ):
        self.worksheet_name = worksheet_name
        self.spreadsheet_url = spreadsheet_url or get_config().GOOGLE_SHEET_URL
        self.store = store
        self.cache_key = cache_key or f'prompt_cache_{worksheet_name}'
        self.rules_cache_key = f'{self.cache_key}_rules:{_spreadsheet_id(self.spreadsheet_url)}'
        self._cached_rules: Optional[List[Dict[str, Any]]] = None

    def _matches_worksheet_name(self, title: str) -> bool:
        # Excel exports cut tab names to 31 characters, so a longer live tab name may start with worksheet_name
        return title.strip().lower().startswith(self.worksheet_name.strip().lower())

    def _fetch_from_google_sheets(self) -> Optional[List[List[Any]]]:
        if not self.spreadsheet_url:
            logger.info(f'No Google Sheet URL configured for "{self.worksheet_name}", skipping Google Sheets fetch.')
            return None

        from src.infrastructure.external.google_sheets_client import get_gsheets

        try:
            spreadsheet = get_gsheets().open_by_url(self.spreadsheet_url)
            # Try exact worksheet lookup first
            try:
                worksheet = spreadsheet.worksheet(self.worksheet_name)
                return worksheet.get_all_values()
            except Exception:
                # Alias / fuzzy lookup fallback
                matching_ws = [w for w in spreadsheet.worksheets() if self._matches_worksheet_name(w.title)]
                if matching_ws:
                    return matching_ws[0].get_all_values()
                raise
        except Exception as e:
            logger.warning(f'Failed to fetch prompt rules from Google Sheet ({self.worksheet_name}): {e}')
            return None

    def load_rows(self, force_refresh: bool = False) -> Optional[List[List[Any]]]:
        """Fetch the raw rows of the worksheet from Google Sheets."""
        values = self._fetch_from_google_sheets()
        if values:
            logger.info(f'Loaded prompt rules for "{self.worksheet_name}" from Google Sheets.')
        return values

    def load_rules(self, force_refresh: bool = False) -> List[Dict[str, Any]]:
        """
        Return the rules from memory, else from Google Sheets, else from the Redis backup copy.

        Raises:
            ExternalServiceError: If the worksheet can't be read or is invalid and there is no backup copy
        """
        if self._cached_rules is not None and not force_refresh:
            return self._cached_rules

        parsed_rules = self._parse_rules(self.load_rows(force_refresh=force_refresh))
        if parsed_rules:
            self._save_backup(parsed_rules)
        else:
            parsed_rules = self._load_backup()
            if not parsed_rules:
                raise ExternalServiceError(
                    f'Prompt rules for "{self.worksheet_name}" could not be loaded from Google Sheets '
                    'and there is no backup copy in Redis'
                )
            logger.warning(f'Using the Redis backup copy of the prompt rules for "{self.worksheet_name}".')

        self._cached_rules = parsed_rules
        return self._cached_rules

    def _parse_rules(self, values: Optional[List[List[Any]]]) -> List[Dict[str, Any]]:
        """Parse, filter by enabled, and sort strictly by section_id. Returns [] if the worksheet is invalid."""
        if not values or len(values) < 2:
            return []

        header = [str(h).strip().lower() if h is not None else '' for h in values[0]]
        rows = values[1:]

        missing = [column for column in REQUIRED_COLUMNS if column not in header]
        if missing:
            logger.error(f'Worksheet "{self.worksheet_name}" is missing required column(s): {", ".join(missing)}')
            return []

        content_idx = header.index('content')
        enabled_idx = header.index('enabled') if 'enabled' in header else None
        section_id_idx = header.index('section_id') if 'section_id' in header else None
        category_idx = header.index('category') if 'category' in header else None
        qa_notes_idx = header.index('qa_notes') if 'qa_notes' in header else None

        # Filter enabled
        if enabled_idx is not None:
            rows = [
                r
                for r in rows
                if enabled_idx < len(r) and r[enabled_idx] not in (None, False, 'False', 'false', 0, '0', 'FALSE')
            ]

        # Sort strictly by section_id
        if section_id_idx is not None:
            rows = sorted(
                rows, key=lambda r: _parse_section_id(r[section_id_idx]) if section_id_idx < len(r) else (2, '')
            )

        parsed_rules = []
        for r in rows:
            if content_idx < len(r) and r[content_idx]:
                rule_text = str(r[content_idx]).strip().replace('\\n', '\n')
                if rule_text:
                    rule_obj = {'content': rule_text}
                    if section_id_idx is not None and section_id_idx < len(r):
                        rule_obj['section_id'] = r[section_id_idx]
                    if category_idx is not None and category_idx < len(r):
                        rule_obj['category'] = str(r[category_idx] or '').strip()
                    if qa_notes_idx is not None and qa_notes_idx < len(r):
                        rule_obj['qa_notes'] = r[qa_notes_idx]
                    parsed_rules.append(rule_obj)

        required = REQUIRED_CATEGORIES.get(self.worksheet_name)
        if required and not any(rule.get('category') == required for rule in parsed_rules):
            logger.error(f'Worksheet "{self.worksheet_name}" has no enabled "{required}" row')
            return []

        return parsed_rules

    def _load_backup(self) -> Optional[List[Dict[str, Any]]]:
        if not self.store:
            return None
        try:
            return self.store.get_object(self.rules_cache_key)
        except Exception as e:
            logger.error(f'Failed to load the prompt rules backup from Redis: {e}')
            return None

    def _save_backup(self, parsed_rules: List[Dict[str, Any]]) -> None:
        if not self.store:
            return
        try:
            self.store.set_object(self.rules_cache_key, parsed_rules, expire_in_seconds=BACKUP_TTL_SECONDS)
        except Exception as e:
            logger.error(f'Failed to save the prompt rules backup to Redis: {e}')
