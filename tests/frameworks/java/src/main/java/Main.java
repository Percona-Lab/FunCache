import jakarta.persistence.*;
import java.sql.*;
import java.util.concurrent.Callable;
import java.util.logging.*;
import org.hibernate.cfg.Configuration;

public class Main {
    @Entity(name = "Product") @Table(name = "products")
    public static class Product {
        @Id public int id;
        public String name;
        public String u;
    }

    static void show(String name, Callable<String> f) {
        try { System.out.println(name + "|" + f.call() + "|" + f.call()); }
        catch (Exception e) { System.out.println(name + ": " + e); }
    }

    public static void main(String[] a) throws Exception {
        LogManager.getLogManager().reset();
        var e = System.getenv();
        String url = "jdbc:mysql://" + e.get("DB_HOST") + ":" + e.get("DB_PORT") + "/" + e.get("DB_NAME");
        try (Connection c = DriverManager.getConnection(url, e.get("DB_USER"), e.get("DB_PASS"))) {
            for (String hint : new String[] {"/* sqlcache: ttl=30s */", ""})
                show("JDBC" + (hint.isEmpty() ? " without" : ""), () -> {
                    try (var s = c.prepareStatement("SELECT " + hint + " u FROM products WHERE id = ?")) {
                        s.setInt(1, 1);
                        var r = s.executeQuery();
                        r.next();
                        return r.getString(1);
                    }
                });
        }
        var cfg = new Configuration().addAnnotatedClass(Product.class)
            .setProperty("hibernate.connection.url", url)
            .setProperty("hibernate.connection.username", e.get("DB_USER"))
            .setProperty("hibernate.connection.password", e.get("DB_PASS"))
            .setProperty("hibernate.connection.autocommit", "true")
            .setProperty("hibernate.use_sql_comments", "true");
        try (var sf = cfg.buildSessionFactory()) {
            show("Hibernate comment", () -> {
                try (var s = sf.openSession()) {
                    return s.createSelectionQuery("from Product where id = :id", Product.class).setParameter("id", 2)
                        .setHint("org.hibernate.comment", "sqlcache: ttl=30s").getSingleResult().u;
                }
            });
            show("Hibernate without", () -> {
                try (var s = sf.openSession()) {
                    return s.createSelectionQuery("from Product where id = :id", Product.class).setParameter("id", 2).getSingleResult().u;
                }
            });
            show("Hibernate without, in a transaction", () -> sf.fromTransaction(s ->
                s.createSelectionQuery("from Product where id = :id", Product.class).setParameter("id", 1)
                    .setHint("org.hibernate.comment", "sqlcache: ttl=30s").getSingleResult().u));
        }
    }
}
