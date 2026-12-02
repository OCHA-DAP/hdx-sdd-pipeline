"""Unit tests for PromptManager."""

from unittest.mock import Mock, patch
from pathlib import Path
import pytest
from jinja2 import TemplateNotFound

from src.domain.exceptions import ExternalServiceError
from src.shared.utils.prompt_manager import PromptManager


class TestPromptManager:
    """Test suite for PromptManager."""

    def test_initialization_with_existing_dir(self):
        """Test initialization with existing prompts directory."""
        with patch('pathlib.Path.exists', return_value=True):
            manager = PromptManager(prompts_dir='prompts')
            assert manager.prompts_dir == Path('prompts')
            assert manager.env is not None

    def test_initialization_with_nonexistent_dir(self):
        """Test initialization with non-existent directory."""
        with patch('src.shared.utils.prompt_manager.Path.exists', return_value=False):
            with pytest.raises(FileNotFoundError, match='Prompts directory not found'):
                PromptManager(prompts_dir='nonexistent')

    @patch('src.shared.utils.prompt_manager.Path.exists')
    @patch('src.shared.utils.prompt_manager.Path.glob')
    def test_get_latest_version(self, mock_glob, mock_exists):
        """Test getting latest version of prompt."""
        mock_exists.return_value = True

        # Mock glob to return some version files
        file1 = Mock()
        file1.name = 'v1.jinja'
        file1.stem = 'v1'

        file2 = Mock()
        file2.name = 'v2.jinja'
        file2.stem = 'v2'

        mock_glob.return_value = [file1, file2]

        with patch('src.shared.utils.prompt_manager.Environment'):
            manager = PromptManager()
            version = manager.get_latest_version('pii_detection')
            assert version == 'v2'

    @patch('src.shared.utils.prompt_manager.Path.exists')
    def test_get_latest_version_no_dir(self, mock_exists):
        """Test getting latest version when prompt dir missing."""
        # First exists call is for init (True), second for get_latest_version (False)
        mock_exists.side_effect = [True, False]

        with patch('src.shared.utils.prompt_manager.Environment'):
            manager = PromptManager()
            version = manager.get_latest_version('pii_detection')
            assert version is None

    @patch('src.shared.utils.prompt_manager.Path.exists')
    @patch('src.shared.utils.prompt_manager.Path.glob')
    def test_get_latest_version_no_files(self, mock_glob, mock_exists):
        """Test getting latest version when no files found."""
        mock_exists.return_value = True
        mock_glob.return_value = []

        with patch('src.shared.utils.prompt_manager.Environment'):
            manager = PromptManager()
            version = manager.get_latest_version('pii_detection')
            assert version is None

    @patch('src.shared.utils.prompt_manager.Path.exists', return_value=True)
    def test_get_prompt_success(self, mock_exists):
        """Test successfully getting a prompt."""
        with patch('src.shared.utils.prompt_manager.Environment') as MockEnv:
            mock_template = Mock()
            mock_template.render.return_value = 'Rendered Prompt'

            mock_env_instance = MockEnv.return_value
            mock_env_instance.get_template.return_value = mock_template

            manager = PromptManager()

            mock_strategy = Mock()
            mock_strategy.load_rules.return_value = [{'section_id': 1, 'content': 'Rule 1'}]

            # Mock get_latest_version to return v1 and mock strategy
            with (
                patch.object(manager, 'get_latest_version', return_value='v1'),
                patch.object(manager, '_get_spreadsheet_strategy', return_value=mock_strategy),
            ):
                prompt = manager.get_prompt('non_pii_classification', context={'key': 'value'})

                assert prompt == 'Rendered Prompt'
                mock_env_instance.get_template.assert_called_with('non_pii_classification/v1.jinja')
                called_kwargs = mock_template.render.call_args[1]
                assert called_kwargs.get('key') == 'value'
                assert 'active_rules' in called_kwargs

    @patch('src.shared.utils.prompt_manager.Path.exists', return_value=True)
    def test_get_prompt_with_explicit_version(self, mock_exists):
        """Test getting a prompt with explicit version."""
        with patch('src.shared.utils.prompt_manager.Environment') as MockEnv:
            mock_template = Mock()
            mock_template.render.return_value = 'V2 Prompt'

            mock_env_instance = MockEnv.return_value
            mock_env_instance.get_template.return_value = mock_template

            manager = PromptManager()

            prompt = manager.get_prompt('non_pii_classification', version='v2')

            assert prompt == 'V2 Prompt'
            mock_env_instance.get_template.assert_called_with('non_pii_classification/v2.jinja')

    @patch('src.shared.utils.prompt_manager.Path.exists', return_value=True)
    def test_get_prompt_not_found(self, mock_exists):
        """Test getting a prompt that doesn't exist."""
        with patch('src.shared.utils.prompt_manager.Environment') as MockEnv:
            mock_env_instance = MockEnv.return_value
            mock_env_instance.get_template.side_effect = TemplateNotFound('template_name')

            manager = PromptManager()

            with patch.object(manager, 'get_latest_version', return_value='v1'):
                with pytest.raises(FileNotFoundError, match='Template not found'):
                    manager.get_prompt('non_pii_classification')

    @patch('src.shared.utils.prompt_manager.Path.exists', return_value=True)
    def test_get_prompt_render_error(self, mock_exists):
        """Test error during rendering propagates."""
        with patch('src.shared.utils.prompt_manager.Environment') as MockEnv:
            mock_template = Mock()
            mock_template.render.side_effect = ValueError('Render error')

            mock_env_instance = MockEnv.return_value
            mock_env_instance.get_template.return_value = mock_template

            manager = PromptManager()

            with patch.object(manager, 'get_latest_version', return_value='v1'):
                with pytest.raises(ValueError, match='Render error'):
                    manager.get_prompt('non_pii_classification')

    @patch('src.shared.utils.prompt_manager.Path.exists', return_value=True)
    def test_get_prompt_no_versions(self, mock_exists):
        """Test getting a prompt when no versions exist."""
        with patch('src.shared.utils.prompt_manager.Environment'):
            manager = PromptManager()

            with patch.object(manager, 'get_latest_version', return_value=None):
                with pytest.raises(FileNotFoundError, match='No versions found'):
                    manager.get_prompt('non_pii_classification')

    def test_get_prompt_places_sheet_rules_by_category(self):
        """Entities and definitions get their own block; other categories form the rules list (FR-SDD-073)."""
        manager = PromptManager()

        detection = manager.get_prompt('pii_detection', context={'column_name': 'Phone', 'sample_values': []})
        reflection = manager.get_prompt('pii_reflection', context={'table_markdown': '| a |'})

        assert '\nPERSON_NAME, EMAIL_ADDRESS, PHONE_NUMBER\n' in detection
        assert '- A date is None UNLESS it is a date of birth of a person.' in detection
        definitions, rules = reflection.split('A dataset is considered:')[1].split('Important rules:')
        assert '- NON_SENSITIVE if it cannot reasonably be used' in definitions
        assert '- Organization email addresses are not personal data.' in rules

    def test_preload_raises_when_sheet_rules_are_unavailable(self):
        """Preload fails when a worksheet can't be read and has no backup copy (FR-SDD-074)."""
        manager = PromptManager()
        strategy = Mock()
        strategy.load_rules.side_effect = ExternalServiceError('sheet unavailable')

        with patch.object(manager, '_get_spreadsheet_strategy', return_value=strategy):
            with pytest.raises(ExternalServiceError):
                manager.preload(['pii_detection'])
