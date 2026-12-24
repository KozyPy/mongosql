import pytest
import fastmongosql


@pytest.fixture
def db():
    db = fastmongosql.connect(":memory:")
    yield db
    db.close()


@pytest.fixture
def users(db):
    return db["users"]
