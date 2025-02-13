// package main

// import (
// 	"time"

// 	clientv3 "go.etcd.io/etcd/client/v3"
// )

// func main() {
// 	client, err := clientv3.New(clientv3.Config{Endpoints: []string{"127.0.0.1:2379"}, DialTimeout: 5 * time.Second})
// 	client.Watch()
// }