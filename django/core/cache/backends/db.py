"Database cache backend."

import base64
import pickle
import random
from datetime import UTC, datetime

from django.conf import settings
from django.core.cache.backends.base import DEFAULT_TIMEOUT, BaseCache
from django.db import DatabaseError, connections, models, router, transaction
from django.utils.timezone import now as tz_now


class Options:
    """A class that will quack like a Django model _meta class.

    This allows cache operations to be controlled by the router
    """

    def __init__(self, table):
        self.db_table = table
        self.app_label = "django_cache"
        self.model_name = "cacheentry"
        self.verbose_name = "cache entry"
        self.verbose_name_plural = "cache entries"
        self.object_name = "CacheEntry"
        self.abstract = False
        self.managed = True
        self.proxy = False
        self.swapped = False


class BaseDatabaseCache(BaseCache):
    def __init__(self, table, params):
        super().__init__(params)
        self._table = table
        options = params.get("OPTIONS", {})
        try:
            self._cull_probability = float(options.get("CULL_PROBABILITY", 0.1))
        except (ValueError, TypeError):
            self._cull_probability = 0.1

        class CacheEntry:
            _meta = Options(table)

        self.cache_model_class = CacheEntry


class DatabaseCache(BaseDatabaseCache):
    # This class uses cursors provided by the database connection. This means
    # it reads expiration values as aware or naive datetimes, depending on the
    # value of USE_TZ and whether the database supports time zones. The ORM's
    # conversion and adaptation infrastructure is then used to avoid comparing
    # aware and naive datetimes accidentally.

    pickle_protocol = pickle.HIGHEST_PROTOCOL

    def get(self, key, default=None, version=None):
        return self.get_many([key], version).get(key, default)

    def get_many(self, keys, version=None):
        if not keys:
            return {}

        key_map = {
            self.make_and_validate_key(key, version=version): key for key in keys
        }

        db = router.db_for_read(self.cache_model_class)
        connection = connections[db]
        quote_name = connection.ops.quote_name
        table = quote_name(self._table)

        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT %s, %s, %s FROM %s WHERE %s IN (%s)"
                % (
                    quote_name("cache_key"),
                    quote_name("value"),
                    quote_name("expires"),
                    table,
                    quote_name("cache_key"),
                    ", ".join(["%s"] * len(key_map)),
                ),
                list(key_map),
            )
            rows = cursor.fetchall()

        result = {}
        expired_keys = []
        convert_expires = self._expires_converter(connection)
        for key, value, expires in rows:
            expires = convert_expires(expires)
            if expires < tz_now():
                expired_keys.append(key)
            else:
                value = connection.ops.process_clob(value)
                value = pickle.loads(base64.b64decode(value.encode(), validate=True))
                result[key_map.get(key)] = value
        self._base_delete_many(expired_keys)
        return result

    def set(self, key, value, timeout=DEFAULT_TIMEOUT, version=None):
        key = self.make_and_validate_key(key, version=version)
        self._base_set_many("set", {key: value}, timeout)

    def add(self, key, value, timeout=DEFAULT_TIMEOUT, version=None):
        key = self.make_and_validate_key(key, version=version)
        return not self._base_set_many("add", {key: value}, timeout)

    def touch(self, key, timeout=DEFAULT_TIMEOUT, version=None):
        key = self.make_and_validate_key(key, version=version)
        return not self._base_set_many("touch", {key: None}, timeout)

    def set_many(self, data, timeout=DEFAULT_TIMEOUT, version=None):
        key_map = {
            self.make_and_validate_key(key, version=version): key for key in data
        }
        safe_data = {key: data[orig] for key, orig in key_map.items()}
        failed_keys = self._base_set_many("set", safe_data, timeout)
        return [key_map[key] for key in failed_keys]

    def _encode(self, value):
        pickled = pickle.dumps(value, self.pickle_protocol)
        # The DB column is expecting a string, so make sure the value is a
        # string, not bytes. Refs #19274.
        return base64.b64encode(pickled).decode("latin1")

    def _expires_converter(self, connection):
        # Normalize the raw "expires" value from the cursor into a comparable
        # datetime (honoring USE_TZ and backend time zone support).
        expression = models.Expression(output_field=models.DateTimeField())
        converters = connection.ops.get_db_converters(
            expression
        ) + expression.get_db_converters(connection)

        def convert(value):
            for converter in converters:
                value = converter(value, expression, connection)
            return value

        return convert

    def _base_set_many(self, mode, data, timeout=DEFAULT_TIMEOUT):
        # data maps made-and-validated keys to values (value is None and unused
        # for "touch"). Returns the keys that were not stored.
        if not data:
            return []
        timeout = self.get_backend_timeout(timeout)
        db = router.db_for_write(self.cache_model_class)
        connection = connections[db]
        quote_name = connection.ops.quote_name
        table = quote_name(self._table)

        with connection.cursor() as cursor:
            now = tz_now()
            now = now.replace(microsecond=0)
            if timeout is None:
                exp = datetime.max
            else:
                tz = UTC if settings.USE_TZ else None
                exp = datetime.fromtimestamp(timeout, tz=tz)
            exp = exp.replace(microsecond=0)
            exp = connection.ops.adapt_datetimefield_value(exp)
            keys = list(data)
            try:
                # Note: typecasting for datetimes is needed by some 3rd party
                # database backends. All core backends work without
                # typecasting, so be careful about changes here - test suite
                # will NOT pick regressions.
                with transaction.atomic(using=db):
                    # Find which keys already exist, and when they expire.
                    cursor.execute(
                        "SELECT %s, %s FROM %s WHERE %s IN (%s)"
                        % (
                            quote_name("cache_key"),
                            quote_name("expires"),
                            table,
                            quote_name("cache_key"),
                            ", ".join(["%s"] * len(keys)),
                        ),
                        keys,
                    )
                    convert_expires = self._expires_converter(connection)
                    existing = {
                        key: convert_expires(expires)
                        for key, expires in cursor.fetchall()
                    }

                    if mode == "touch":
                        present = [key for key in keys if key in existing]
                        if present:
                            cursor.execute(
                                "UPDATE %s SET %s = %%s WHERE %s IN (%s)"
                                % (
                                    table,
                                    quote_name("expires"),
                                    quote_name("cache_key"),
                                    ", ".join(["%s"] * len(present)),
                                ),
                                [exp, *present],
                            )
                        return [key for key in keys if key not in existing]

                    # "set" overwrites any entry; "add" only overwrites an
                    # expired one (a live entry is a failure to store).
                    to_store = {}
                    failed_keys = []
                    for key, value in data.items():
                        if mode == "add" and key in existing and existing[key] >= now:
                            failed_keys.append(key)
                        else:
                            to_store[key] = value

                    # Cull before inserting: this keeps the new rows safe from a
                    # CULL_FREQUENCY=0 cache (whose _cull() clears the table) and
                    # lets _cull() free room for the batch. A write may grow the
                    # table to MAX_ENTRIES before culling, so size the check by
                    # the new rows less that tolerated one (a single new key then
                    # matches set()). MAX_ENTRIES is a soft target: an oversized
                    # batch into a near-empty table can still overshoot.
                    new_keys = [key for key in to_store if key not in existing]
                    if (
                        new_keys
                        and self._cull_probability
                        and random.random() <= self._cull_probability
                    ):
                        cursor.execute("SELECT COUNT(*) FROM %s" % table)
                        num = cursor.fetchone()[0]
                        projected = num + len(new_keys) - 1
                        if projected > self._max_entries:
                            self._cull(db, cursor, now, projected)

                    # Replace existing entries with a delete + bulk insert, so
                    # new and updated keys share one insert path.
                    replace = [key for key in to_store if key in existing]
                    if replace:
                        cursor.execute(
                            "DELETE FROM %s WHERE %s IN (%s)"
                            % (
                                table,
                                quote_name("cache_key"),
                                ", ".join(["%s"] * len(replace)),
                            ),
                            replace,
                        )

                    if to_store:
                        self._bulk_insert(cursor, connection, table, to_store, exp)
                    return failed_keys
            except DatabaseError:
                # To be threadsafe, updates/inserts are allowed to fail
                # silently; the whole batch is then reported as failed.
                return keys

    def _bulk_insert(self, cursor, connection, table, data, exp):
        quote_name = connection.ops.quote_name
        # A None per column tells bulk_insert_sql() to emit plain, uncast
        # placeholders (only Oracle casts, and it skips None fields), matching
        # the single-row INSERT.
        fields = [None, None, None]
        items = list(data.items())
        # Batch to stay under the backend's max query parameters. The IN clauses
        # above aren't batched, matching get_many()/delete_many().
        batch_size = connection.ops.bulk_batch_size(fields, items)
        insert = "INSERT INTO %s (%s, %s, %s) " % (
            table,
            quote_name("cache_key"),
            quote_name("value"),
            quote_name("expires"),
        )
        for offset in range(0, len(items), batch_size):
            batch = items[offset : offset + batch_size]
            placeholder_rows = [["%s", "%s", "%s"] for _ in batch]
            values_sql = connection.ops.bulk_insert_sql(fields, placeholder_rows)
            params = []
            for key, value in batch:
                params += [key, self._encode(value), exp]
            cursor.execute(insert + values_sql, params)

    def delete(self, key, version=None):
        key = self.make_and_validate_key(key, version=version)
        return self._base_delete_many([key])

    def delete_many(self, keys, version=None):
        keys = [self.make_and_validate_key(key, version=version) for key in keys]
        self._base_delete_many(keys)

    def _base_delete_many(self, keys):
        if not keys:
            return False

        db = router.db_for_write(self.cache_model_class)
        connection = connections[db]
        quote_name = connection.ops.quote_name
        table = quote_name(self._table)

        with connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM %s WHERE %s IN (%s)"
                % (
                    table,
                    quote_name("cache_key"),
                    ", ".join(["%s"] * len(keys)),
                ),
                keys,
            )
            return bool(cursor.rowcount)

    def has_key(self, key, version=None):
        key = self.make_and_validate_key(key, version=version)

        db = router.db_for_read(self.cache_model_class)
        connection = connections[db]
        quote_name = connection.ops.quote_name

        now = tz_now().replace(microsecond=0, tzinfo=None)

        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT %s FROM %s WHERE %s = %%s and %s > %%s"
                % (
                    quote_name("cache_key"),
                    quote_name(self._table),
                    quote_name("cache_key"),
                    quote_name("expires"),
                ),
                [key, connection.ops.adapt_datetimefield_value(now)],
            )
            return cursor.fetchone() is not None

    def _cull(self, db, cursor, now, num):
        if self._cull_frequency == 0:
            self.clear()
        else:
            connection = connections[db]
            table = connection.ops.quote_name(self._table)
            cursor.execute(
                "DELETE FROM %s WHERE %s < %%s"
                % (
                    table,
                    connection.ops.quote_name("expires"),
                ),
                [connection.ops.adapt_datetimefield_value(now)],
            )
            deleted_count = cursor.rowcount
            remaining_num = num - deleted_count
            cull_num = remaining_num // self._cull_frequency
            if cull_num > 0 and remaining_num > self._max_entries:
                cursor.execute(
                    connection.ops.cache_key_culling_sql() % table, [cull_num]
                )
                last_cache_key = cursor.fetchone()
                if last_cache_key:
                    cursor.execute(
                        "DELETE FROM %s WHERE %s < %%s"
                        % (
                            table,
                            connection.ops.quote_name("cache_key"),
                        ),
                        [last_cache_key[0]],
                    )

    def clear(self):
        db = router.db_for_write(self.cache_model_class)
        connection = connections[db]
        table = connection.ops.quote_name(self._table)
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM %s" % table)
