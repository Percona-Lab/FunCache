// The same steps as in go/main.go and App.java. URI = through FunCache, DIRECT = the server.
const { MongoClient } = require('mongodb'), assert = require('assert');
const T = 'sqlcache: ttl=60s';
(async () => {
  const c = new MongoClient(process.env.URI), d = new MongoClient(process.env.DIRECT), name = 'node' + Date.now();
  await c.connect(); const x = c.db('drivers').collection(name), y = d.db('drivers').collection(name);
  await x.insertMany([...Array(700).keys()].map(i => ({ _id: i, g: i % 7, t: 'row ' + i })));
  const all = () => x.find({}, { comment: T }).sort({ _id: 1 }).toArray(), one = () => x.findOne({ _id: 5 }, { comment: T });
  const count = () => x.countDocuments({ g: 1 }, { comment: T }), sum = () => x.aggregate([{ $group: { _id: '$g', n: { $sum: 1 } } }, { $sort: { _id: 1 } }], { comment: T }).toArray();
  const before = []; for (const f of [all, one, count, sum]) before.push(JSON.stringify(await f()));
  assert.equal(JSON.parse(before[0]).length, 700);
  await y.updateOne({ _id: 5 }, { $set: { t: 'new' } }); await y.deleteMany({ g: 1 });       // past the proxy
  for (const [i, f] of [all, one, count, sum].entries()) assert.equal(JSON.stringify(await f()), before[i], 'from the cache ' + i);
  assert.equal(await x.countDocuments({ g: 1 }), 0);
  await x.updateOne({ _id: 5 }, { $set: { t: 'mine' } }); assert.equal((await one()).t, 'mine', 'own write');
  if (process.env.SET) {
    await c.withSession(s => s.withTransaction(async () => { await x.insertOne({ _id: 9000 }, { session: s }); await x.updateOne({ _id: 5 }, { $set: { t: 'trx' } }, { session: s }); }));
    assert.equal((await one()).t, 'trx');
    const w = x.watch(); const next = w.next(); await new Promise(r => setTimeout(r, 300)); await x.insertOne({ _id: 9001 }); assert.equal((await next).documentKey._id, 9001); await w.close();
  }
  await Promise.all([...Array(200).keys()].map(i => x.find({ _id: { $gt: i % 10 } }, { comment: T }).batchSize(50).toArray().then(r => assert(r.length > 500))));
  await x.drop(); await c.close(); await d.close(); console.log('ok node', require('mongodb/package.json').version);
})().catch(e => { console.error(e); process.exit(1); });
