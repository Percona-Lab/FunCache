<?php
require 'vendor/autoload.php';
$e = getenv();
function show($name, $f) {
    try { echo "$name|{$f()}|{$f()}\n"; } catch (Throwable $x) { echo "$name: {$x->getMessage()}\n"; }
}
$pdo = new PDO("mysql:host=$e[DB_HOST];port=$e[DB_PORT];dbname=$e[DB_NAME]", $e['DB_USER'], $e['DB_PASS']);
$raw = function ($hint) use ($pdo) {
    $s = $pdo->prepare("SELECT $hint u FROM products WHERE id = ?");
    $s->execute([1]);
    return $s->fetchColumn();
};
show('PDO', fn() => $raw('/* sqlcache: ttl=30s */'));
show('PDO without', fn() => $raw(''));

$db = new Illuminate\Database\Capsule\Manager;
$db->addConnection(['driver' => 'mysql', 'host' => $e['DB_HOST'], 'port' => $e['DB_PORT'], 'database' => $e['DB_NAME'], 'username' => $e['DB_USER'], 'password' => $e['DB_PASS']]);
$db->setAsGlobal();
$db->bootEloquent();
class Product extends Illuminate\Database\Eloquent\Model {}
show('Laravel query builder', fn() => $db->table('products')->selectRaw('/* sqlcache: ttl=30s */ id, u')->where('id', 1)->first()->u);
show('Laravel Eloquent', fn() => Product::query()->selectRaw('/* sqlcache: ttl=30s */ *')->where('id', 2)->first()->u);
show('Laravel without', fn() => Product::query()->where('id', 2)->first()->u);

$dbal = Doctrine\DBAL\DriverManager::getConnection(['driver' => 'pdo_mysql', 'host' => $e['DB_HOST'], 'port' => (int)$e['DB_PORT'], 'dbname' => $e['DB_NAME'], 'user' => $e['DB_USER'], 'password' => $e['DB_PASS']]);
show('Doctrine DBAL', fn() => $dbal->createQueryBuilder()->select('/* sqlcache: ttl=30s */ u')->from('products')->where('id = ?')->setParameter(0, 2)->executeQuery()->fetchOne());
