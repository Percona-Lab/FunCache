# Adding the comment in each framework

The examples were run through FunCache with MySQL 8.4 (`tests/frameworks` in the FunCache repository). Where a framework is not listed, use its
way to run plain SQL, or anything that adds a comment to the statement.

## Python

```python
# PyMySQL; mysqlclient and Connector/Python work the same way. Connect with autocommit=True
cursor.execute("SELECT /* sqlcache: ttl=30s */ name FROM products WHERE id = %s", (1,))
```

**SQLAlchemy.** The normal engine opens a transaction, and these ask the database. Use a second one for reads:

```python
cached_reads = engine.execution_options(isolation_level="AUTOCOMMIT")   # same pool

q = select(Product).where(Product.category_id == 5).prefix_with("/* sqlcache: ttl=30s */")
with Session(cached_reads) as s:
    rows = s.scalars(q).all()
```

**Django** has no function for comments. This adds it to the queries that run inside of `with`:

```python
from contextlib import contextmanager
from django.db import connection

@contextmanager
def sqlcache(ttl, using=connection):
    def add_hint(execute, sql, params, many, context):
        if sql.startswith("SELECT "):
            sql = f"SELECT /* sqlcache: ttl={ttl} */ " + sql[7:]
        return execute(sql, params, many, context)
    with using.execute_wrapper(add_hint):
        yield

with sqlcache("30s"):
    products = list(Product.objects.filter(category_id=5))   # list(): the query must run inside
```

A queryset runs when it is used, so evaluate it inside of the block. It has no effect in `transaction.atomic()` or with `ATOMIC_REQUESTS`.

## JavaScript and TypeScript

```js
// mysql2
await pool.query("SELECT /* sqlcache: ttl=30s */ name FROM products WHERE id = ?", [1]);

// Knex
await knex("products").where({ category_id: 5 }).comment("sqlcache: ttl=30s");

// TypeORM
await repo.createQueryBuilder("p").where("p.category_id = :c", { c: 5 }).comment("sqlcache: ttl=30s").getMany();

// Sequelize: plain SQL
await sequelize.query("SELECT /* sqlcache: ttl=30s */ id, name FROM products WHERE category_id = :c",
  { replacements: { c: 5 }, type: QueryTypes.SELECT });

// Drizzle: plain SQL
await db.execute(sql`SELECT /* sqlcache: ttl=30s */ id, name FROM products WHERE category_id = ${5}`);
```

## Ruby on Rails

```ruby
Product.where(category_id: 5).annotate("sqlcache: ttl=30s")
```

The query cache of Rails itself works before this one, within a request.

## PHP

```php
// PDO
$s = $pdo->prepare("SELECT /* sqlcache: ttl=30s */ name FROM products WHERE id = ?");

// Laravel: Eloquent and the query builder
Product::query()->selectRaw('/* sqlcache: ttl=30s */ *')->where('category_id', 5)->get();

// Doctrine DBAL
$conn->createQueryBuilder()->select('/* sqlcache: ttl=30s */ id, name')->from('products');
```

## Go

```go
db.Query("SELECT /* sqlcache: ttl=30s */ name FROM products WHERE id = ?", 1)

// GORM, with gorm.io/hints
db.Clauses(hints.Comment("select", "sqlcache: ttl=30s")).Where("category_id = ?", 5).Find(&products)
```

## Java

```java
conn.prepareStatement("SELECT /* sqlcache: ttl=30s */ name FROM products WHERE id = ?");

// Hibernate and JPA: needs the setting hibernate.use_sql_comments=true
session.createSelectionQuery("from Product where categoryId = :c", Product.class)
    .setParameter("c", 5)
    .setHint("org.hibernate.comment", "sqlcache: ttl=30s")
    .getResultList();
```

Reads in a transaction (`@Transactional`) go to the database, and connections need autocommit on.

## .NET

```csharp
// MySqlConnector
new MySqlCommand("SELECT /* sqlcache: ttl=30s */ name FROM products WHERE id = @id", conn);

// Entity Framework Core
db.Products.TagWith("sqlcache: ttl=30s").Where(p => p.CategoryId == 5).ToList();
```
