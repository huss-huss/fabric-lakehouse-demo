import pytest

from lakehouse.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    return get_spark("tests")
