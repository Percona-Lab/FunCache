const E = process.env;
const conn = { host: E.DB_HOST, port: +E.DB_PORT, user: E.DB_USER, password: E.DB_PASS, database: E.DB_NAME };
const show = async (name, f) => {
  try { console.log(`${name}|${await f()}|${await f()}`); } catch (e) { console.log(`${name}: ${e}`); }
};
(async () => {
  const c = await require("mysql2/promise").createConnection(conn);
  const HINT = "/* sqlcache: ttl=30s */";
  await show("mysql2 query()", async () => (await c.query(`SELECT ${HINT} u FROM products WHERE id = ?`, [1]))[0][0].u);
  await show("mysql2 execute()", async () => (await c.execute(`SELECT ${HINT} u FROM products WHERE id = ?`, [2]))[0][0].u);
  await show("mysql2 without", async () => (await c.query("SELECT u FROM products WHERE id = ?", [1]))[0][0].u);

  const knex = require("knex")({ client: "mysql2", connection: conn });
  await show("Knex hintComment()", async () => (await knex("products").select("u", "name").where({ id: 1 }).hintComment("sqlcache: ttl=30s"))[0].u);
  await show("Knex comment()", async () => (await knex("products").select("u", "id").where({ id: 1 }).comment("sqlcache: ttl=30s"))[0].u);
  await show("Knex without", async () => (await knex("products").select("u", "name").where({ id: 1 }))[0].u);
  await knex.destroy();

  require("reflect-metadata");
  const { DataSource, EntitySchema } = require("typeorm");
  const Product = new EntitySchema({ name: "Product", tableName: "products", columns: { id: { type: Number, primary: true }, name: { type: String }, u: { type: String } } });
  const ds = await new DataSource({ type: "mysql", host: conn.host, port: conn.port, username: conn.user, password: conn.password, database: conn.database, entities: [Product] }).initialize();
  const typeorm = (hint) => async () => {
    let q = ds.getRepository(Product).createQueryBuilder("p").where("p.id = :id", { id: 2 });
    if (hint) q = q.comment("sqlcache: ttl=30s");
    return (await q.getOne()).u;
  };
  await show("TypeORM comment()", typeorm(true));
  await show("TypeORM without", typeorm(false));
  await ds.destroy();

  const { Sequelize, QueryTypes } = require("sequelize");
  const s = new Sequelize(conn.database, conn.user, conn.password, { host: conn.host, port: conn.port, dialect: "mysql", logging: false });
  await show("Sequelize query()", async () => (await s.query(`SELECT ${HINT} id, u FROM products WHERE id = :id`, { replacements: { id: 1 }, type: QueryTypes.SELECT }))[0].u);
  await s.close();

  const { drizzle } = require("drizzle-orm/mysql2");
  const { sql } = require("drizzle-orm");
  const db = drizzle({ client: c });
  await show("Drizzle sql``", async () => (await db.execute(sql`SELECT /* sqlcache: ttl=30s */ name, u FROM products WHERE id = ${1}`))[0][0].u);
  await c.end();
})();
