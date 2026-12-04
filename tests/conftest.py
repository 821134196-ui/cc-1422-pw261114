import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest

from tests.helpers import Harness


@pytest.fixture
def make_app():
    def factory(**kwargs):
        return Harness(**kwargs)
    return factory
