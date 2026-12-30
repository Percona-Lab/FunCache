import os
from contextlib import contextmanager
E = os.environ
H, PORT, U, PW, DB = E["DB_HOST"], int(E["DB_PORT"]), E["DB_USER"], E["DB_PASS"], E["DB_NAME"]


def show(name, f):
    try:
        print(f"{name}|{f()}|{f()}")
    except Exception as e:
        print(f"{name}: {e!r}")


import pymysql
c = pymysql.connect(host=H, port=PORT, user=U, password=PW, database=DB, autocommit=True)
def raw(hint):
    with c.cursor() as k:
        k.execute(f"SELECT {hint} u FROM products WHERE id = %s", (1,))
        return k.fetchone()[0]
show("PyMySQL", lambda: raw("/* sqlcache: ttl=30s */"))
show("PyMySQL without", lambda: raw(""))

import sqlalchemy as sa
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, Session
class Base(DeclarativeBase): pass
class Product(Base):
    __tablename__ = "products"
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str]
    u: Mapped[str]
url = sa.URL.create("mysql+pymysql", U, PW, H, PORT, DB)
plain = sa.create_engine(url)
auto = plain.execution_options(isolation_level="AUTOCOMMIT")
def alchemy(engine, hint):
    q = sa.select(Product).where(Product.id == 2)
    if hint:
        q = q.prefix_with("/* sqlcache: ttl=30s */")
    with Session(engine) as s:
        return s.scalars(q).one().u
show("SQLAlchemy", lambda: alchemy(auto, True))
show("SQLAlchemy without", lambda: alchemy(auto, False))
# Its default is a transaction around everything, and these always ask the database.
show("SQLAlchemy without autocommit", lambda: alchemy(plain, True))

pymysql.install_as_MySQLdb()
pymysql.version_info = (2, 2, 7, "final", 0)
import django
from django.conf import settings
settings.configure(DATABASES={"default": {"ENGINE": "django.db.backends.mysql", "HOST": H, "PORT": PORT, "USER": U, "PASSWORD": PW, "NAME": DB}}, INSTALLED_APPS=[])
django.setup()
from django.db import connection, models, transaction
class P(models.Model):
    name = models.CharField(max_length=100)
    u = models.CharField(max_length=36)
    class Meta:
        app_label, db_table, managed = "t", "products", False

@contextmanager
def sqlcache(ttl, using=connection):
    def add_hint(execute, sql, params, many, context):
        if sql.startswith("SELECT "):
            sql = f"SELECT /* sqlcache: ttl={ttl} */ " + sql[7:]
        return execute(sql, params, many, context)
    with using.execute_wrapper(add_hint):
        yield

def dj():
    with sqlcache("30s"):
        return list(P.objects.filter(id=1, name="one"))[0].u
def dj_atomic():
    with transaction.atomic():
        return dj()
show("Django", dj)
show("Django without", lambda: P.objects.get(id=1, name="one").u)
show("Django without, in atomic()", dj_atomic)
show("Django raw()", lambda: P.objects.raw("SELECT /* sqlcache: ttl=30s */ id, name, u FROM products WHERE id = %s", [2])[0].u)
