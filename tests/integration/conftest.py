import pytest

from cdr_billing.generator.reference_tables import write_all_reference_tables


@pytest.fixture
def reference_paths(tmp_path):
    ref_dir = tmp_path / "reference"
    return write_all_reference_tables(str(ref_dir))
