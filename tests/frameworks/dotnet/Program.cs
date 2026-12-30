using Microsoft.EntityFrameworkCore;
using MySqlConnector;

string E(string k) => Environment.GetEnvironmentVariable(k)!;
var cs = $"server={E("DB_HOST")};port={E("DB_PORT")};user={E("DB_USER")};password={E("DB_PASS")};database={E("DB_NAME")}";
void Show(string name, Func<string> f)
{
    // The driver resets a connection before using it again, which brings the default character set of the server.
    // Such connections do not share results with new ones, so the first call does not count.
    try { f(); Console.WriteLine($"{name}|{f()}|{f()}"); } catch (Exception e) { Console.WriteLine($"{name}: {e.Message}"); }
}
string Raw(string hint)
{
    using var c = new MySqlConnection(cs);
    c.Open();
    using var k = new MySqlCommand($"SELECT {hint} u FROM products WHERE id = @id", c);
    k.Parameters.AddWithValue("@id", 1);
    return k.ExecuteScalar()!.ToString()!;
}
Show("MySqlConnector", () => Raw("/* sqlcache: ttl=30s */"));
Show("MySqlConnector without", () => Raw(""));
Show("Entity Framework TagWith", () => { using var db = new Shop(cs); return db.Products.TagWith("sqlcache: ttl=30s").Where(p => p.Id == 2).Single().U; });
Show("Entity Framework without", () => { using var db = new Shop(cs); return db.Products.Where(p => p.Id == 2).Single().U; });

class Product { public int Id { get; set; } public string Name { get; set; } = ""; public string U { get; set; } = ""; }
class Shop(string cs) : DbContext
{
    public DbSet<Product> Products => Set<Product>();
    protected override void OnConfiguring(DbContextOptionsBuilder o) => o.UseMySql(cs, new MySqlServerVersion(new Version(8, 4)));
    protected override void OnModelCreating(ModelBuilder m) => m.Entity<Product>().ToTable("products");
}
