// The same steps as in node/app.js and go/main.go. URI = through FunCache, DIRECT = the server.
import static com.mongodb.client.model.Filters.*;
import static com.mongodb.client.model.Updates.set;

import com.mongodb.client.*;
import com.mongodb.client.model.CountOptions;
import java.util.*;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.bson.Document;

public class App {
  static final String T = "sqlcache: ttl=60s";

  static void want(Object a, Object b, String what) {
    if (!Objects.equals(a, b)) throw new AssertionError(what + ": " + a + " != " + b);
  }

  public static void main(String[] args) {
    try (MongoClient c = MongoClients.create(System.getenv("URI")); MongoClient d = MongoClients.create(System.getenv("DIRECT"))) {
      String name = "java" + System.nanoTime();
      MongoCollection<Document> x = c.getDatabase("drivers").getCollection(name), y = d.getDatabase("drivers").getCollection(name);
      x.insertMany(IntStream.range(0, 700).mapToObj(i -> new Document("_id", i).append("g", i % 7).append("t", "row " + i)).toList());
      Supplier<String> one = () -> x.find(eq("_id", 5)).comment(T).first().getString("t");
      List<Document> group = List.of(Document.parse("{$group: {_id: '$g', n: {$sum: 1}}}"), Document.parse("{$sort: {_id: 1}}"));
      List<Supplier<Object>> fs = List.of(
          () -> x.find().sort(new Document("_id", 1)).comment(T).into(new ArrayList<>()),
          one::get,
          () -> x.countDocuments(eq("g", 1), new CountOptions().comment(T)),
          () -> x.aggregate(group).comment(T).into(new ArrayList<>()));
      List<Object> before = fs.stream().map(Supplier::get).toList();
      want(((List<?>) before.get(0)).size(), 700, "rows");
      y.updateOne(eq("_id", 5), set("t", "new")); // past the proxy
      y.deleteMany(eq("g", 1));
      for (int i = 0; i < fs.size(); i++) want(fs.get(i).get(), before.get(i), "from the cache " + i);
      want(x.countDocuments(eq("g", 1)), 0L, "without the cache");
      x.updateOne(eq("_id", 5), set("t", "mine"));
      want(one.get(), "mine", "own write");
      if (System.getenv("SET") != null && !System.getenv("SET").isEmpty()) {
        try (ClientSession s = c.startSession()) {
          s.withTransaction(() -> { x.insertOne(s, new Document("_id", 9000)); return x.updateOne(s, eq("_id", 5), set("t", "trx")); });
        }
        want(one.get(), "trx", "transaction");
        try (var w = x.watch().cursor()) {
          x.insertOne(new Document("_id", 9001));
          want(w.next().getDocumentKey().getInt32("_id").getValue(), 9001, "change stream");
        }
      }
      IntStream.range(0, 200).parallel().forEach(i -> {
        if (x.find(gt("_id", i % 10)).batchSize(50).comment(T).into(new ArrayList<>()).size() <= 500) throw new AssertionError("at the same time");
      });
      x.drop();
      System.out.println("ok java");
    }
  }
}
