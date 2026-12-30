create table products_t (id int primary key, name varchar(100), category_id int);
insert into products_t values (1, 'one', 5), (2, 'two', 5);
create view products as select id, name, category_id, (select uuid()) u from products_t;
