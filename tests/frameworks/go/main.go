package main

import (
	"database/sql"
	"fmt"
	"os"

	_ "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/hints"
)

type Product struct {
	ID   int
	Name string
	U    string
}

func show(name string, f func() (string, error)) {
	a, e1 := f()
	b, e2 := f()
	if e1 != nil || e2 != nil {
		fmt.Println(name+":", e1, e2)
		return
	}
	fmt.Printf("%s|%s|%s\n", name, a, b)
}

func main() {
	e := os.Getenv
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s", e("DB_USER"), e("DB_PASS"), e("DB_HOST"), e("DB_PORT"), e("DB_NAME"))
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		panic(err)
	}
	raw := func(hint string) func() (string, error) {
		return func() (u string, err error) {
			err = db.QueryRow("SELECT "+hint+" u FROM products WHERE id = ?", 1).Scan(&u)
			return
		}
	}
	show("database/sql", raw("/* sqlcache: ttl=30s */"))
	show("database/sql without", raw(""))

	g, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		panic(err)
	}
	show("GORM hints.Comment", func() (string, error) {
		var p Product
		r := g.Clauses(hints.Comment("select", "sqlcache: ttl=30s")).Where("id = ?", 2).Find(&p)
		return p.U, r.Error
	})
	show("GORM without", func() (string, error) {
		var p Product
		r := g.Where("id = ?", 2).Find(&p)
		return p.U, r.Error
	})
}
