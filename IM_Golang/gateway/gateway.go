package main

import (
	"IM/proto/pb"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

var etcd_client *clientv3.Client
var redis_client *redis.Client
var table = map[string]*grpc.ClientConn{}
var uid_connections = map[string]*websocket.Conn{}

const UserService = "/service/user_service"
const FriendService = "/service/friend_service"
const MessageService = "/service/message_service"
const FileService = "/service/file_service"
const TransmitService = "/service/transmit_service"
const SpeechService = "/service/speech_service"
const Service = "/service/" //因为网关要监听所有子服务，所以这里直接监听/service这个目录

var upgrade = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true //允许所有跨域请求
	},
}

func WebSocketUpgrade(c *gin.Context) {
	log.Println("func WebSocketUpgrade()")

	//1.将HTTP连接升级为WebSocket连接
	conn, err := upgrade.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Fatalf("upgrade.Upgrade() to WebSocket connection failed: %v\n", err)
		return
	}
	log.Println("WebSocket connection succeed")

	//然后客户端会发送一条且只会发送这一条WebSocket消息，客户端通过这条WebSocket消息告诉服务端自己的会话id
	//2.接收客户端的WebSocket消息
	_, message, err := conn.ReadMessage()
	if err != nil {
		log.Fatalf("WebSocket conn.ReadMessage() failed")
		conn.Close()
		return
	}

	var req pb.ClientAuthenticationReq
	//2.将WebSocket消息反序列化
	err = proto.Unmarshal(message, &req)
	if err != nil {
		log.Fatalf("WebSocket proto.Unmarshal() failed")
		conn.Close()
		return
	}

	session_id := req.GetSessionId()
	//3.在会话缓存中查找会话信息，不存在则关闭WebSocket连接
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("session_id is not in redis, close the WebSocket connection")
		conn.Close()
		return
	}

	//4.会话信息存在，添加长连接管理
	uid_connections[user_id] = conn
}

func GetPhoneVerifyCode(c *gin.Context) {
	log.Println("func GetPhoneVerifyCode()")

	//Gin处理路由:
	var req pb.PhoneVerifyCodeReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//net/http处理路由:
	//取出请求body，反序列化body为pb.PhoneVerifyCodeReq
	// var req pb.PhoneVerifyCodeReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetPhoneVerifyCode(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetPhoneVerifyCode() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func UserRegister(c *gin.Context) {
	log.Println("func UserRegister()")

	//Gin处理路由，取出http body:
	var req pb.UserRegisterReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//net/http处理路由，去除http body:
	//取出请求body，反序列化body为pb.PhoneVerifyCodeReq
	// var req pb.UserRegisterReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.UserRegister(ctx, &req)
	if err != nil {
		log.Fatalf("client.UserRegister() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func UserLogin(c *gin.Context) {
	log.Println("func UserLogin()")

	var req pb.UserLoginReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//取出请求body，反序列化body为pb.PhoneVerifyCodeReq
	// var req pb.UserLoginReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.UserLogin(ctx, &req)
	if err != nil {
		log.Fatalf("client.UserLogin() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func PhoneRegister(c *gin.Context) {
	log.Println("func PhoneRegister()")

	var req pb.PhoneRegisterReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//取出请求body，反序列化body为pb.PhoneVerifyCodeReq
	// var req pb.PhoneRegisterReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.PhoneRegister(ctx, &req)
	if err != nil {
		log.Fatalf("client.PhoneRegister() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func PhoneLogin(c *gin.Context) {
	log.Println("func PhoneLogin()")

	var req pb.PhoneLoginReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	// //取出请求body，反序列化body为pb.PhoneVerifyCodeReq
	// var req pb.PhoneLoginReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.PhoneLogin(ctx, &req)
	if err != nil {
		log.Fatalf("client.PhoneLogin() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func GetUserInfo(c *gin.Context) {
	log.Println("func GetUserInfo()")

	var req pb.GetUserInfoReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.GetUserInfoReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetUserInfo(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetUserInfo() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func SetAvatar(c *gin.Context) {
	log.Println("func SetAvatar()")

	var req pb.SetUserAvatarReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.SetUserAvatarReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.SetUserAvatar(ctx, &req)
	if err != nil {
		log.Fatalf("client.SetUserAvatar() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func SetNickname(c *gin.Context) {
	log.Println("func SetNickname()")

	var req pb.SetUserNicknameReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.SetUserNicknameReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.SetUserNickname(ctx, &req)
	if err != nil {
		log.Fatalf("client.SetUserNickname() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func SetDescription(c *gin.Context) {
	log.Println("func SetDescription()")

	var req pb.SetUserDescriptionReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.SetUserDescriptionReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.SetUserDescription(ctx, &req)
	if err != nil {
		log.Fatalf("client.SetUserDescription() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func SetPhone(c *gin.Context) {
	log.Println("func SetPhone()")

	var req pb.SetUserPhoneNumberReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.SetUserPhoneNumberReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.SetUserPhoneNumber(ctx, &req)
	if err != nil {
		log.Fatalf("client.SetUserPhoneNumber() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func GetFriendList(c *gin.Context) {
	log.Println("func GetFriendList()")

	var req pb.GetFriendListReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.GetFriendListReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[FriendService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewFriendServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetFriendList(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetFriendList() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.把反序列化结果写入http response的body中
	// w.Write(data)
	c.Data(http.StatusOK, "application/octet-stream", data)
}
func FriendAdd(c *gin.Context) {
	log.Println("func FriendAdd()")

	var req pb.FriendAddReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.FriendAddReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FriendService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewFriendServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.FriendAdd(ctx, &req)
	if err != nil {
		log.Fatalf("client.FriendAdd() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//4.若子服务处理业务成功，且当前能获取到被申请方的websocket连接，则向被申请方通知“好友申请事件”
	ws_conn, exists := uid_connections[req.GetRespondentId()]
	if rsp.GetSuccess() && exists {
		log.Fatalf("找到被申请人: %v 的WebSocket连接, 对其进行好有申请通知\n", req.GetRespondentId())
		user_info, err := getUserInfo(req.GetRequestId(), req.GetRespondentId())
		if err != nil {
			log.Fatalf("getUserInfo failed()")
			// w.WriteHeader(404)
			c.Status(http.StatusNotFound)
			return
		}
		var notify pb.NotifyMessage
		notify.NotifyType = pb.NotifyType_FRIEND_ADD_APPLY_NOTIFY
		notify.GetFriendAddApply().UserInfo = &user_info
		data, err := proto.Marshal(&notify)
		if err != nil {
			log.Fatalf("proto.Marshal(&notify) failed: %v\n", err)
			// w.WriteHeader(404)
			c.Status(http.StatusNotFound)
			return
		}
		ws_conn.WriteMessage(websocket.BinaryMessage, data)
	}

	//5.向申请方返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func FriendAdd(): %v apply %v to be friend over", req.GetUserId(), req.GetRespondentId())
}
func FriendAddProcess(c *gin.Context) {
	log.Println("func AddFriendProcess()")

	var req pb.FriendAddProcessReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.FriendAddProcessReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FriendService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewFriendServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.FriendAddProcess(ctx, &req)
	if err != nil {
		log.Fatalf("client.FriendAddProcess() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//4.若处理人同意成为好友，且子服务处理业务成功，说明两人已经能够成为好友，通过WebSocket通知双方建立会话
	if req.GetAgree() && rsp.GetSuccess() {
		process_user_info, err := getUserInfo(req.GetRequestId(), user_id)
		if err != nil {
			log.Fatalf("func FriendAddProcess(): getUserInfo() failed, user_id: %v\n", user_id)
			var rsp pb.FriendAddProcessRsp
			rsp.Success = false
			rsp.Errmsg = "通知处理人创建会话失败, 未找到处理人信息"
			data, _ := proto.Marshal(&rsp)
			// w.Write(data)
			c.Data(http.StatusNotFound, "application/octet-stream", data)
			return
		}
		apply_user_info, err := getUserInfo(req.GetRequestId(), req.GetApplyUserId())
		if err != nil {
			log.Fatalf("func FriendAddProcess(): getUserInfo() failed, user_id: %v\n", user_id)
			var rsp pb.FriendAddProcessRsp
			rsp.Success = false
			rsp.Errmsg = "通知申请人创建会话失败, 未找到申请人信息"
			data, _ := proto.Marshal(&rsp)
			// w.Write(data)
			c.Data(http.StatusNotFound, "application/octet-stream", data)
			return
		}
		process_ws_conn, exists := uid_connections[user_id]
		if !exists {
			log.Println("处理人不在线, 不进行websocket通知创建会话(不是报错, 只是因为不在线不通知)")
		}
		apply_ws_conn, exists := uid_connections[req.GetApplyUserId()]
		if !exists {
			log.Println("申请人不在线, 不进行websocket通知创建会话(不是报错, 只是因为不在线不通知)")
		}
		//将处理结果给处理者通知
		var notify_msg_process pb.NotifyMessage
		notify_msg_process.NotifyType = pb.NotifyType_CHAT_SESSION_CREATE_NOTIFY
		notify_msg_process.GetNewChatSessionInfo().ChatSessionInfo.SingleChatFriendId = &req.ApplyUserId
		notify_msg_process.GetNewChatSessionInfo().ChatSessionInfo.ChatSessionId = rsp.GetNewSessionId()
		notify_msg_process.GetNewChatSessionInfo().ChatSessionInfo.ChatSessionName = apply_user_info.GetNickname()
		notify_msg_process.GetNewChatSessionInfo().ChatSessionInfo.Avatar = apply_user_info.GetAvatar()
		notify_process, _ := proto.Marshal(&notify_msg_process)
		process_ws_conn.WriteMessage(websocket.BinaryMessage, notify_process)

		//将处理结果给申请者通知
		var notify_msg_apply pb.NotifyMessage
		notify_msg_apply.NotifyType = pb.NotifyType_CHAT_SESSION_CREATE_NOTIFY
		notify_msg_apply.GetNewChatSessionInfo().ChatSessionInfo.SingleChatFriendId = &user_id
		notify_msg_apply.GetNewChatSessionInfo().ChatSessionInfo.ChatSessionId = rsp.GetNewSessionId()
		notify_msg_apply.GetNewChatSessionInfo().ChatSessionInfo.ChatSessionName = process_user_info.GetNickname()
		notify_msg_apply.GetNewChatSessionInfo().ChatSessionInfo.Avatar = process_user_info.GetAvatar()
		notify_apply, _ := proto.Marshal(&notify_msg_apply)
		apply_ws_conn.WriteMessage(websocket.BinaryMessage, notify_apply)
	}
	//5.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func FriendAddProcess(): %v apply %v to be friend over", req.GetApplyUserId(), user_id)
}
func FriendRemove(c *gin.Context) {
	log.Println("func RemoveFriend()")

	var req pb.FriendRemoveReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.FriendRemoveReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FriendService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewFriendServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.FriendRemove(ctx, &req)
	if err != nil {
		log.Fatalf("client.FriendRemove() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//4.对被删除者进行通知，不在线就不通知
	peer_conn, exists := uid_connections[req.GetPeerId()]
	if !exists {
		log.Println("被删除者不在线, 不进行通知")
	} else {
		var notify pb.NotifyMessage
		notify.NotifyType = pb.NotifyType_FRIEND_REMOVE_NOTIFY
		notify.GetFriendRemove().UserId = user_id
		data, _ := proto.Marshal(&notify)
		peer_conn.WriteMessage(websocket.BinaryMessage, data)
	}

	//5.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func FriendRemove() over")
}
func FriendSearch(c *gin.Context) {
	log.Println("func SearchFriend()")

	var req pb.FriendSearchReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.FriendSearchReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FriendService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewFriendServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.FriendSearch(ctx, &req)
	if err != nil {
		log.Fatalf("client.FriendSearch() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	// w.WriteHeader(404)
	// 	c.Status(http.StatusNotFound)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func FriendSearch() over")
}
func GetPendingFriendEvents(c *gin.Context) {
	log.Println("func GetPendingFriendEvents()")

	var req pb.GetPendingFriendEventListReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.GetPendingFriendEventListReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FriendService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewFriendServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetPendingFriendEventList(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetPendingFriendEventList() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }

	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func GetPendingFriendEvents() over")
}
func GetChatSessionList(c *gin.Context) {
	log.Println("func GetChatSessionList()")

	var req pb.GetChatSessionListReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.GetChatSessionListReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FriendService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewFriendServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetChatSessionList(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetChatSessionList() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }

	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func GetChatSessionList() over")
}
func ChatSessionCreate(c *gin.Context) {
	log.Println("func ChatSessionCreate()")

	var req pb.ChatSessionCreateReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.ChatSessionCreateReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FriendService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewFriendServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.ChatSessionCreate(ctx, &req)
	if err != nil {
		log.Fatalf("client.ChatSessionCreate() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func ChatSessionCreate() over")
}
func GetChatSessionMember(c *gin.Context) {
	log.Println("func GetChatSessionMember()")

	var req pb.GetChatSessionMemberReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.GetChatSessionMemberReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FriendService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewFriendServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetChatSessionMember(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetChatSessionMember() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func GetChatSessionMember() over")
}
func GetHistoryMsg(c *gin.Context) {
	log.Println("func GetHistoryMsg()")

	var req pb.GetHistoryMsgReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.GetHistoryMsgReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[MessageService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewMsgStorageServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetHistoryMsg(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetHistoryMsg() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }

	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func GetHistoryMsg() over")
}
func GetRecent(c *gin.Context) {
	log.Println("func GetRecent()")

	var req pb.GetRecentMsgReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.GetRecentMsgReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[MessageService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewMsgStorageServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetRecentMsg(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetRecentMsg() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func GetRecentMsg() over")
}
func MsgSearch(c *gin.Context) {
	log.Println("func MsgSearch()")

	var req pb.MsgSearchReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.MsgSearchReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[MessageService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewMsgStorageServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.MsgSearch(ctx, &req)
	if err != nil {
		log.Fatalf("client.MsgSearch() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func MsgSearch() over")
}

func GetSingleFile(c *gin.Context) {
	log.Println("func GetSingleFile()")

	var req pb.GetSingleFileReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.GetSingleFileReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FileService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewFileServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetSingleFile(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetSingleFile() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func GetSingleFile() over")
}
func GetMultiFiles(c *gin.Context) {
	log.Println("func GetMultiFiles()")

	var req pb.GetMultiFileReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.GetMultiFileReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FileService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewFileServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetMultiFile(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetMultiFiles() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func GetMultiFiles() over")
}
func PutSingleFile(c *gin.Context) {
	log.Println("func PutSingleFile()")

	var req pb.PutSingleFileReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.PutSingleFileReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FileService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewFileServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.PutSingleFile(ctx, &req)
	if err != nil {
		log.Fatalf("client.PutSingleFile() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func PutSingleFile() over")
}
func PutMultiFiles(c *gin.Context) {
	log.Println("func PutMultiFiles()")

	var req pb.PutMultiFileReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.PutMultiFileReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[FileService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewFileServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.PutMultiFile(ctx, &req)
	if err != nil {
		log.Fatalf("client.PutMultiFiles() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func PutMultiFiles() over")
}
func SpeechRecognition(c *gin.Context) {
	log.Println("func SpeechRecognition()")

	var req pb.SpeechRecognitionReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.SpeechRecognitionReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[SpeechService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewSpeechServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.SpeechRecognition(ctx, &req)
	if err != nil {
		log.Fatalf("client.SpeechRecognition() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//4.返回HTTP Response
	rsp_body, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func SpeechRecognition() over")
}
func NewMessage(c *gin.Context) {
	log.Println("func NewMessage()")

	var req pb.NewMessageReq
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		log.Fatalf("io.ReadAll(c.Request.Body) failed: %v", err)
		c.Status(http.StatusNotFound)
		return
	}

	//1.取出请求body，反序列化body为pb.GetUserInfoReq
	// var req pb.NewMessageReq
	// var body []byte
	// if _, err := r.Body.Read(body); err != nil {
	// 	log.Fatalf("r.Body.Read(body) failed")
	// 	w.WriteHeader(404)
	// 	return
	// }

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//2.客户端身份识别鉴权
	var session_id = req.GetSessionId()
	if session_id == "" {
		log.Fatalf("session_id is null")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	user_id, err := redis_client.Get(context.Background(), session_id).Result()
	if err != nil {
		log.Fatalf("redis_client.Get() failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	//3.填充user_id进req，将请求转发给子服务进行处理
	req.UserId = &user_id

	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取FriendService子服务的*grpc.ClientConn
	conn, exists := table[TransmitService]
	if !exists {
		log.Fatalf("TransmitService's not online, request failed\n")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//FriendService在线，rpc请求FriendService
	client := pb.NewMsgTransmitServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetTransmitTarget(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetTransmitTarget() rpc failed")
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}

	//4.将消息组织子服务(消息转发子服务)组织好的消息推送给目标用户
	if rsp.GetSuccess() {
		for i := 0; i < len(rsp.GetTargetIdList()); i++ {
			notify_id := rsp.GetTargetIdList()[i]
			if notify_id == user_id {
				continue //不用通知自己
			}
			target_conn, exists := uid_connections[notify_id]
			if !exists {
				//表示当前目标通知用户不在线，那就不通知，这个用户上线时会自动获取历史消息
				continue
			}
			var notify pb.NotifyMessage
			notify.NotifyType = pb.NotifyType_CHAT_MESSAGE_NOTIFY
			notify.GetNewMessageInfo().MessageInfo = rsp.GetMessage()
			data, err := proto.Marshal(&notify)
			if err != nil {
				log.Fatalf("func NewMessage(): proto.Marshal(&notify) failed: %v\n", err)
				continue
			}
			target_conn.WriteMessage(websocket.BinaryMessage, data)
		}
	}

	//5.返回HTTP Response
	//这里不再返回rpc返回的response(准确说是不再把rpc的response放在HTTP Response的有效载荷中，这里这样说就是方便了)，
	//因为rpc的response包含了很多消息，太大了，这里简单返回一个response即可
	var new_rsp pb.NewMessageRsp
	new_rsp.Success = rsp.GetSuccess()
	new_rsp.Errmsg = rsp.GetErrmsg()
	new_rsp.RequestId = req.GetRequestId()

	rsp_body, err := proto.Marshal(&new_rsp)
	if err != nil {
		log.Fatalf("HTTP Response proto.Marshal() failed: %v\n", err)
		// w.WriteHeader(404)
		c.Status(http.StatusNotFound)
		return
	}
	// _, err = w.Write(rsp_body)
	// if err != nil {
	// 	log.Fatalf("w.Write(rsp_body) failed: %v\n", err)
	// 	w.WriteHeader(404)
	// 	return
	// }
	c.Data(http.StatusOK, "application/octet-stream", rsp_body)
	log.Println("func NewMessage() over")
}

// 功能函数
func getUserInfo(req_id string, user_id string) (pb.UserInfo, error) {
	log.Println("func getUserInfo()")
	var req pb.GetUserInfoReq
	req.UserId = &user_id

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		return pb.UserInfo{}, errors.New("UserService's not online")
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetUserInfo(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetUserInfo() rpc failed")
		return pb.UserInfo{}, errors.New("client.GetUserInfo() rpc failed")
	}

	return *rsp.GetUserInfo(), nil
}

func main() {
	fmt.Println("gateway.go")

	//使用Gin来注册路由
	r := gin.Default()

	r.Any("/service/user/get_phone_verify_code", GetPhoneVerifyCode)
	r.Any("/service/user/username_register", UserRegister)
	r.Any("/service/user/username_login", UserLogin)
	r.Any("/service/user/phone_register", PhoneRegister)
	r.Any("/service/user/phone_login", PhoneLogin)
	r.Any("/service/user/get_user_info", GetUserInfo)
	r.Any("/service/user/set_avatar", SetAvatar)
	r.Any("/service/user/set_nickname", SetNickname)
	r.Any("/service/user/set_description", SetDescription)
	r.Any("/service/user/set_phone", SetPhone)
	r.Any("/service/friend/get_friend_list", GetFriendList)
	r.Any("/service/friend/add_friend_apply", FriendAdd)
	r.Any("/service/friend/add_friend_process", FriendAddProcess)
	r.Any("/service/friend/remove_friend", FriendRemove)
	r.Any("/service/friend/search_friend", FriendSearch)
	r.Any("/service/friend/get_pending_friend_events", GetPendingFriendEvents)
	r.Any("/service/friend/get_chat_session_list", GetChatSessionList)
	r.Any("/service/friend/create_chat_session", ChatSessionCreate)
	r.Any("/service/friend/get_chat_session_member", GetChatSessionMember)
	r.Any("/service/message_storage/get_history", GetHistoryMsg)
	r.Any("/service/message_storage/get_recent", GetRecent)
	r.Any("/service/message_storage/search_history", MsgSearch)
	r.Any("/service/message_transmit/new_message", NewMessage)
	r.Any("/service/file/get_single_file", GetSingleFile)
	r.Any("/service/file/get_multi_file", GetMultiFiles)
	r.Any("/service/file/put_single_file", PutSingleFile)
	r.Any("/service/file/put_multi_file", PutMultiFiles)
	r.Any("/service/speech/recognition", SpeechRecognition)
	r.Any("/ws", WebSocketUpgrade)

	//注册普通HTTP请求路由
	// http.HandleFunc("/service/user/get_phone_verify_code", GetPhoneVerifyCode)
	// http.HandleFunc("/service/user/username_register", UserRegister)
	// http.HandleFunc("/service/user/username_login", UserLogin)
	// http.HandleFunc("/service/user/phone_register", PhoneRegister)
	// http.HandleFunc("/service/user/phone_login", PhoneLogin)
	// http.HandleFunc("/service/user/get_user_info", GetUserInfo)
	// http.HandleFunc("/service/user/set_avatar", SetAvatar)
	// http.HandleFunc("/service/user/set_nickname", SetNickname)
	// http.HandleFunc("/service/user/set_description", SetDescription)
	// http.HandleFunc("/service/user/set_phone", SetPhone)
	// http.HandleFunc("/service/friend/get_friend_list", GetFriendList)
	// http.HandleFunc("/service/friend/add_friend_apply", FriendAdd)
	// http.HandleFunc("/service/friend/add_friend_process", FriendAddProcess)
	// http.HandleFunc("/service/friend/remove_friend", FriendRemove)
	// http.HandleFunc("/service/friend/search_friend", FriendSearch)
	// http.HandleFunc("/service/friend/get_pending_friend_events", GetPendingFriednEvents)
	// http.HandleFunc("/service/friend/get_chat_session_list", GetChatSessionList)
	// http.HandleFunc("/service/friend/create_chat_session", ChatSessionCreate)
	// http.HandleFunc("/service/friend/get_chat_session_member", GetChatSessionMember)
	// http.HandleFunc("/service/message_storage/get_history", GetHistoryMsg)
	// http.HandleFunc("/service/message_storage/get_recent", GetRecent)
	// http.HandleFunc("/service/message_storage/search_history", MsgSearch)
	// http.HandleFunc("/service/message_transmit/new_message", NewMessage)
	// http.HandleFunc("/service/file/get_single_file", GetSingleFile)
	// http.HandleFunc("/service/file/get_multi_file", GetMultiFiles)
	// http.HandleFunc("/service/file/put_single_file", PutSingleFile)
	// http.HandleFunc("/service/file/put_multi_file", PutMultiFiles)
	// http.HandleFunc("/service/speech/recognition", SpeechRecognition)
	// //注册websocket请求路由(在本项目中，客户端只会请求一次建立websocket，
	// //建立了websocket连接后，服务端只会收到一个WebSocket消息(这条消息是客户端告诉服务端自己的会话id的)，然后服务端就不会再收到这个客户端的其他websocket消息了)
	// //这里注册的就是请求建立websocket连接时的url，服务端处理收到的第一个WebSocket消息的处理逻辑在WebSocketUpgrade中
	// http.HandleFunc("/ws", WebSocketUpgrade)

	//注册etcd客户端
	etcd_client, _ = clientv3.New(clientv3.Config{Endpoints: []string{"127.0.0.1:2379"}, DialTimeout: 5 * time.Second})
	//注册redis客户端
	redis_client = redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", Password: "", DB: 0})

	//声明监听目录
	watchChan := etcd_client.Watch(context.Background(), Service, clientv3.WithPrefix())
	go func() {
		//Watch机制
		for watchResp := range watchChan {
			for _, event := range watchResp.Events {
				if event.Type == mvccpb.PUT {
					log.Printf("服务上线: key: %s, value: %s\n", event.Kv.Key, event.Kv.Value)
					//服务上线之后，直接建立rpc连接，当然grpc.NewClient函数并没有真正建立连接，rpc连接是在第一个rpc调用时建立的，
					//这里我们要的是grpc.NewClient的返回值conn* grpc.ClientConn
					conn, err := grpc.NewClient(string(event.Kv.Value))
					if err != nil {
						log.Fatalf("grpc.NewClient failed,target service: %s, ip: %s\n", string(event.Kv.Key), string(event.Kv.Value))
						continue
					}
					table[string(event.Kv.Key)] = conn
				}
				if event.Type == mvccpb.DELETE {
					log.Printf("服务下线: key: %s, value: %s\n", event.Kv.Key, event.Kv.Value)
					delete(table, string(event.Kv.Value))
				}
			}
		}
	}()

	//启动http服务器
	// http.ListenAndServe("0.0.0.0:8080", nil)
	r.Run("0.0.0.0:8080")
}
