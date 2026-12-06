""" The in-memory read cache must hit on a DB with a base path.

``BaseDB.read`` looked the cache up by full path (``base_path + key``)
but stored the result under the caller's ``key``. With base path ``/``
and absolute keys the two coincide, so ``dynamodb://table`` was fine;
on ``dynamodb://table/diesel_gym`` they never matched and every read
went back to the backend. ``db_obj_new`` reads ``/.configs/objdb`` each
time, so building N objects cost N extra GetItems (measured in prod:
20 diesel_gym users = 40 GetItems, 8.8 s).

These tests count ``get_raw`` calls, so a regression shows up as a
number rather than as a slow Lambda.
"""
import os

import pytest

import kydb
from kydb.objdb import DBOBJ_CONFIG_PATH
from kydb.tests.test_objdb import DBOBJ_CONFIG, Greeter  # noqa: F401

DYNAMODB_TABLE = os.environ.get('KINYU_UNITTEST_DYNAMODB', 'kydb-test-table')


def _count_get_raw(db):
    """ Wrap ``db.get_raw`` on the instance and return the call log. """
    calls = []
    orig = db.get_raw

    def counting(key):
        calls.append(key)
        return orig(key)

    db.get_raw = counting
    return calls


@pytest.fixture(params=['memory', 'dynamodb'])
def based_db(request):
    """ A fresh DB with a non-root base path on each backend. """
    if request.param == 'dynamodb':
        request.getfixturevalue('local_backends')
        url = f'dynamodb://{DYNAMODB_TABLE}/unittests/base_path_cache'
    else:
        url = 'memory://base_path_cache/diesel_gym'

    db = kydb.connect(url)
    db.clear_cache()
    assert db.base_path != '/'
    return db


def test_read_hits_cache_with_base_path(based_db):
    db = based_db
    db['/my/key'] = 123
    db.clear_cache()
    calls = _count_get_raw(db)

    for _ in range(5):
        assert db['/my/key'] == 123
        # The relative spelling is the same object.
        assert db['my/key'] == 123

    assert len(calls) == 1


def test_db_obj_new_reads_objdb_config_once(based_db):
    """ The diesel_gym case: building N objects is not N config reads. """
    db = based_db
    db.upload_objdb_config(DBOBJ_CONFIG)
    for i in range(20):
        db.new('Greeter', f'/users/u{i:03d}').write()

    db.clear_cache()
    calls = _count_get_raw(db)

    users = [db[f'/users/u{i:03d}'] for i in range(20)]
    assert all(isinstance(u, Greeter) for u in users)
    # One GetItem per user plus one for the config -- not two per user.
    assert len(calls) == 21
    assert calls.count(db._get_full_path(DBOBJ_CONFIG_PATH)) == 1


def test_refresh_key_flushes_full_path_entry(based_db):
    db = based_db
    db['/a'] = 1
    db['/b'] = 2
    db.clear_cache()
    assert db['/a'] == 1 and db['/b'] == 2
    calls = _count_get_raw(db)

    db.refresh('a')  # relative spelling flushes the absolute entry
    assert db['/a'] == 1
    assert db['/b'] == 2
    assert len(calls) == 1

    # Refreshing a key that isn't cached is a no-op, not a KeyError.
    db.refresh('/never/read')


def test_delete_evicts_cache_with_base_path(based_db):
    db = based_db
    db['/gone'] = 'x'
    assert db['/gone'] == 'x'

    db.delete('/gone')
    assert not db.exists('/gone')
    with pytest.raises(KeyError):
        db['/gone']


@pytest.mark.parametrize('empty', [{}, [], 0, '', None])
def test_falsy_values_are_cache_hits(based_db, empty):
    """ ``if not res`` used to treat a cached {} as a miss: an empty
    /rewards/stars was re-read once per AKUser built on diesel_gym. """
    db = based_db
    db['/rewards/stars'] = empty
    db.clear_cache()
    calls = _count_get_raw(db)

    for _ in range(5):
        assert db['/rewards/stars'] == empty

    assert len(calls) == 1
    assert db.read('/rewards/stars', reload=True) == empty
    assert len(calls) == 2
