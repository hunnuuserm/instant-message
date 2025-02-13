package main

import (
	"IM/proto/pb"
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

var etcd_client *clientv3.Client
var table = map[string]*grpc.ClientConn{}

const UserService = "/service/user_service"
const FriendService = "/service/friend_service"
const MessageService = "/service/message_service"
const FileService = "/service/file_service"
const TransmitService = "/service/transmit_service"
const SpeechService = "/service/speech_service"
const Service = "/service/" //因为网关要监听所有子服务，所以这里直接监听/service这个目录

func GetPhoneVerifyCode(w http.ResponseWriter, r *http.Request) {
	log.Println("func GetPhoneVerifyCode()")

	//去除请求body，反序列化body为pb.PhoneVerifyCodeReq
	var req pb.PhoneVerifyCodeReq
	var body []byte
	if _, err := r.Body.Read(body); err != nil {
		log.Fatalf("r.Body.Read(body) failed")
	}

	if err := proto.Unmarshal(body, &req); err != nil {
		log.Fatalf("proto.Unmarshal failed")
	}
	// ctx, _ := context.WithTimeout(context.Background(), time.Second)
	// etcd_client.Get(context.Background(), UserService)这是直接向etcd请求UserService，网络消耗大。
	//这里重新采用Watch机制，Watch的回调会在本地自动的保存已上线的服务地址，删除下线的服务地址

	//获取UserService子服务的*grpc.ClientConn
	conn, exists := table[UserService]
	if !exists {
		log.Fatalf("UserService's not online, request failed\n")
		w.WriteHeader(404)
		return
	}

	//UserService在线，rpc请求UserService
	client := pb.NewUserServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rsp, err := client.GetPhoneVerifyCode(ctx, &req)
	if err != nil {
		log.Fatalf("client.GetPhoneVerifyCode() rpc failed")
		w.WriteHeader(404)
		return
	}

	//反序列化rpc的响应
	data, err := proto.Marshal(rsp)
	if err != nil {
		log.Fatalf("proto.Marshal(rsp) serialize failed")
		w.WriteHeader(404)
		return
	}
	//把反序列化结果写入http response的body中
	w.Write(data)
}
func UserNameRegister(w http.ResponseWriter, r *http.Request) {
	fmt.Println("UserNameRegister")
}
func UserNameLogin(w http.ResponseWriter, r *http.Request) {
	fmt.Println("UserNameLogin")
}
func PhoneRegister(w http.ResponseWriter, r *http.Request) {
	fmt.Println("PhoneRegister")
}
func PhoneLogin(w http.ResponseWriter, r *http.Request) {
	fmt.Println("PhoneLogin")
}
func GetUserInfo(w http.ResponseWriter, r *http.Request) {
	fmt.Println("GetUserInfo")
}
func SetAvatar(w http.ResponseWriter, r *http.Request) {
	fmt.Println("SetAvatar")
}
func SetNickname(w http.ResponseWriter, r *http.Request) {
	fmt.Println("SetNickname")
}
func SetDescription(w http.ResponseWriter, r *http.Request) {
	fmt.Println("SetDescription")
}
func SetPhone(w http.ResponseWriter, r *http.Request) {
	fmt.Println("SetPhone")
}
func GetFriendList(w http.ResponseWriter, r *http.Request) {
	fmt.Println("GetFriendList")
}
func AddFriendApply(w http.ResponseWriter, r *http.Request) {
	fmt.Println("AddFriendApply")
}
func AddFriendProcess(w http.ResponseWriter, r *http.Request) {
	fmt.Println("AddFriendProcess")
}
func RemoveFriend(w http.ResponseWriter, r *http.Request) {
	fmt.Println("RemoveFriend")
}
func SearchFriend(w http.ResponseWriter, r *http.Request) {
	fmt.Println("SearchFriend")
}
func GetPendingFriednEvents(w http.ResponseWriter, r *http.Request) {
	fmt.Println("GetPendingFriednEvents")
}
func GetChatSessionList(w http.ResponseWriter, r *http.Request) {
	fmt.Println("GetChatSessionList")
}
func CreateChatSession(w http.ResponseWriter, r *http.Request) {
	fmt.Println("CreateChatSession")
}
func GetChatSessionMember(w http.ResponseWriter, r *http.Request) {
	fmt.Println("GetChatSessionMember")
}
func GetHistory(w http.ResponseWriter, r *http.Request) {
	fmt.Println("GetHistory")
}
func GetRecent(w http.ResponseWriter, r *http.Request) {
	fmt.Println("GetRecent")
}
func SearchHistory(w http.ResponseWriter, r *http.Request) {
	fmt.Println("SearchHistory")
}
func NewMessage(w http.ResponseWriter, r *http.Request) {
	fmt.Println("NewMessage")
}
func GetSingleFile(w http.ResponseWriter, r *http.Request) {
	fmt.Println("GetSingleFile")
}
func GetMultipleFiles(w http.ResponseWriter, r *http.Request) {
	fmt.Println("GetMultipleFiles")
}
func PutSingleFile(w http.ResponseWriter, r *http.Request) {
	fmt.Println("PutSingleFile")
}
func PutMultipleFiles(w http.ResponseWriter, r *http.Request) {
	fmt.Println("PutMultipleFiles")
}
func SpeechRecognition(w http.ResponseWriter, r *http.Request) {
	fmt.Println("SpeechRecognition")
}
func main() {
	fmt.Println("gateway.go")
	//注册路由
	http.HandleFunc("/service/user/get_phone_verify_code", GetPhoneVerifyCode)
	http.HandleFunc("/service/user/username_register", UserNameRegister)
	http.HandleFunc("/service/user/username_login", UserNameLogin)
	http.HandleFunc("/service/user/phone_register", PhoneRegister)
	http.HandleFunc("/service/user/phone_login", PhoneLogin)
	http.HandleFunc("/service/user/get_user_info", GetUserInfo)
	http.HandleFunc("/service/user/set_avatar", SetAvatar)
	http.HandleFunc("/service/user/set_nickname", SetNickname)
	http.HandleFunc("/service/user/set_description", SetDescription)
	http.HandleFunc("/service/user/set_phone", SetPhone)
	http.HandleFunc("/service/friend/get_friend_list", GetFriendList)
	http.HandleFunc("/service/friend/add_friend_apply", AddFriendApply)
	http.HandleFunc("/service/friend/add_friend_process", AddFriendProcess)
	http.HandleFunc("/service/friend/remove_friend", RemoveFriend)
	http.HandleFunc("/service/friend/search_friend", SearchFriend)
	http.HandleFunc("/service/friend/get_pending_friend_events", GetPendingFriednEvents)
	http.HandleFunc("/service/friend/get_chat_session_list", GetChatSessionList)
	http.HandleFunc("/service/friend/create_chat_session", CreateChatSession)
	http.HandleFunc("/service/friend/get_chat_session_member", GetChatSessionMember)
	http.HandleFunc("/service/message_storage/get_history", GetHistory)
	http.HandleFunc("/service/message_storage/get_recent", GetRecent)
	http.HandleFunc("/service/message_storage/search_history", SearchHistory)
	http.HandleFunc("/service/message_transmit/new_message", NewMessage)
	http.HandleFunc("/service/file/get_single_file", GetSingleFile)
	http.HandleFunc("/service/file/get_multi_file", GetMultipleFiles)
	http.HandleFunc("/service/file/put_single_file", PutSingleFile)
	http.HandleFunc("/service/file/put_multi_file", PutMultipleFiles)
	http.HandleFunc("/service/speech/recognition", SpeechRecognition)

	//注册etcd客户端
	etcd_client, _ = clientv3.New(clientv3.Config{Endpoints: []string{"127.0.0.1:2379"}, DialTimeout: 5 * time.Second})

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
}
