import os

import pytest

from app.cache import Cache
from app.db import Db


@pytest.fixture
async def db():
    d = Db(os.environ["DATABASE_URL"])
    await d.connect()
    await d.reset()
    yield d
    await d.close()


@pytest.fixture
async def cache():
    c = Cache(os.environ["REDIS_URL"])
    await c.flush()
    yield c
    await c.close()
