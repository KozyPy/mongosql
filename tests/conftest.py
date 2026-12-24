import pytest
import mongosql


@pytest.fixture
def db():
    db = mongosql.connect(":memory:")
    yield db
    db.close()


@pytest.fixture
def users(db):
    return db["users"]
