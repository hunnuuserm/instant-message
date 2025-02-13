package main

import (
	"context"
	"fmt"
	"log"

	"github.com/redis/go-redis/v9"
)

// var ctx = context.Background()

func main() {
	log.SetFlags(log.Lshortfile)
	log.Println("test.go")
	defer log.Println("~test.go")
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", Password: "", DB: 0})
	rdb.Set(context.Background(), "111", "111", 0)
	rdb.Set(context.Background(), "222", "222", 0)
	rdb.Set(context.Background(), "333", "333", 0)
	val, _ := rdb.Get(context.Background(), "111").Result()
	fmt.Println(val)
	rdb.Del(context.Background(), "222")
	// _, err := rdb.Ping(ctx).Result()
	// if err != nil {
	// 	log.Fatalf("Failed to connect to redis")
	// }
	// log.Println("connect to redis successfully!")

}
