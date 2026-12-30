require "active_record"
ActiveRecord::Base.establish_connection(adapter: "trilogy", host: ENV["DB_HOST"], port: ENV["DB_PORT"].to_i,
  username: ENV["DB_USER"], password: ENV["DB_PASS"], database: ENV["DB_NAME"])
class Product < ActiveRecord::Base
  self.primary_key = "id"
end
def show(name)
  puts "#{name}|#{yield}|#{yield}"
rescue => e
  puts "#{name}: #{e.class} #{e.message}"
end
show("ActiveRecord annotate") { Product.where(id: 1).annotate("sqlcache: ttl=30s").to_a.first.u }
show("ActiveRecord optimizer_hints") { Product.where(id: 2).optimizer_hints("sqlcache: ttl=30s").to_a.first.u }
show("ActiveRecord without") { Product.where(id: 1).to_a.first.u }
show("ActiveRecord without, in a transaction") { Product.transaction { Product.where(id: 1).annotate("sqlcache: ttl=30s").to_a.first.u } }
