// The same steps as in node/app.js and App.java. URI = through FunCache, DIRECT = the server.
package main

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const T = "sqlcache: ttl=60s"

func ok(err error) {
	if err != nil {
		panic(err)
	}
}
func want(yes bool, what string, got any) {
	if !yes {
		panic(fmt.Sprint(what, ": ", got))
	}
}

func main() {
	ctx := context.Background()
	c, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("URI")))
	ok(err)
	d, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("DIRECT")))
	ok(err)
	name := fmt.Sprint("go", time.Now().UnixNano())
	x, y := c.Database("drivers").Collection(name), d.Database("drivers").Collection(name)
	var rows []any
	for i := range 700 {
		rows = append(rows, bson.M{"_id": i, "g": i % 7, "t": fmt.Sprint("row ", i)})
	}
	_, err = x.InsertMany(ctx, rows)
	ok(err)
	time.Sleep(5 * time.Millisecond) // What is read in the same millisecond as an own write is not kept.
	list := func(cur *mongo.Cursor, err error) any {
		ok(err)
		var r []bson.M
		ok(cur.All(ctx, &r))
		return r
	}
	one := func() any {
		var r bson.M
		ok(x.FindOne(ctx, bson.M{"_id": 5}, options.FindOne().SetComment(T)).Decode(&r))
		return r
	}
	text := func() any { return one().(bson.M)["t"] }
	fs := []func() any{
		func() any { return list(x.Find(ctx, bson.M{}, options.Find().SetComment(T).SetSort(bson.M{"_id": 1}))) },
		one,
		func() any { n, err := x.CountDocuments(ctx, bson.M{"g": 1}, options.Count().SetComment(T)); ok(err); return n },
		func() any {
			p := bson.A{bson.M{"$match": bson.M{"g": bson.M{"$gte": 0, "$lt": 100}, "_id": bson.M{"$gte": 0}, "t": bson.M{"$ne": nil}}}, bson.M{"$group": bson.D{{"_id", "$g"}, {"n", bson.M{"$sum": 1}}}}, bson.M{"$sort": bson.M{"_id": 1}}}
			return list(x.Aggregate(ctx, p, options.Aggregate().SetComment(T)))
		},
	}
	var before []any
	for _, f := range fs {
		before = append(before, f())
	}
	want(len(before[0].([]bson.M)) == 700, "rows", before[0])
	_, err = y.UpdateOne(ctx, bson.M{"_id": 5}, bson.M{"$set": bson.M{"t": "new"}}) // past the proxy
	ok(err)
	_, err = y.DeleteMany(ctx, bson.M{"g": 1})
	ok(err)
	for i, f := range fs {
		got := f()
		want(reflect.DeepEqual(got, before[i]), fmt.Sprint("from the cache ", i), got)
	}
	n, err := x.CountDocuments(ctx, bson.M{"g": 1})
	ok(err)
	want(n == 0, "without the cache", n)
	_, err = x.UpdateOne(ctx, bson.M{"_id": 5}, bson.M{"$set": bson.M{"t": "mine"}})
	ok(err)
	want(text() == "mine", "own write", text())
	if os.Getenv("SET") != "" {
		s, err := c.StartSession()
		ok(err)
		_, err = s.WithTransaction(ctx, func(ctx context.Context) (any, error) {
			if _, err := x.InsertOne(ctx, bson.M{"_id": 9000}); err != nil {
				return nil, err
			}
			return x.UpdateOne(ctx, bson.M{"_id": 5}, bson.M{"$set": bson.M{"t": "trx"}})
		})
		ok(err)
		s.EndSession(ctx)
		want(text() == "trx", "transaction", text())
		w, err := x.Watch(ctx, mongo.Pipeline{})
		ok(err)
		_, err = x.InsertOne(ctx, bson.M{"_id": 9001})
		ok(err)
		want(w.Next(ctx), "change stream", w.Err())
		w.Close(ctx)
	}
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Go(func() {
			r := list(x.Find(ctx, bson.M{"_id": bson.M{"$gt": i % 10}}, options.Find().SetComment(T).SetBatchSize(50)))
			want(len(r.([]bson.M)) > 500, "at the same time", r)
		})
	}
	wg.Wait()
	ok(x.Drop(ctx))
	ok(c.Disconnect(ctx))
	fmt.Println("ok go")
}
