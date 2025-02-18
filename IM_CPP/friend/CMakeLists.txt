# 1.添加cmake版本说明
cmake_minimum_required(VERSION 3.1.3)
# 2.声明工程名称
project(file_server)

# 3.设置头文件默认搜索路径
include_directories(${CMAKE_CURRENT_BINARY_DIR})
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../common)
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../third/include)
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../proto/pb)
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../proto/pb)
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../odb/)
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../odb/src/)

#4.
include(../common.cmake)

#5.声明pb文件，好有子服务用到了用户自服务和消息存储子服务，所以这里也要把user.proto和message.proto加进来
# Generated sources
set(friend_proto_src "../proto/pb/friend.pb.cc")
set(friend_proto_hdr "../proto/pb/friend.pb.h")
set(friend_grpc_src "../proto/pb/friend.grpc.pb.cc")
set(friend_grpc_hdr "../proto/pb/friend.grpc.pb.h")
set(base_proto_src "../proto/pb/base.pb.cc")
set(base_proto_hdr "../proto/pb/base.pb.h")

set(user_proto_src "../proto/pb/user.pb.cc")
set(user_proto_hdr "../proto/pb/user.pb.h")
set(user_grpc_src "../proto/pb/user.grpc.pb.cc")
set(user_grpc_hdr "../proto/pb/user.grpc.pb.h")
set(message_proto_src "../proto/pb/message.pb.cc")
set(message_proto_hdr "../proto/pb/message.pb.h")
set(message_grpc_src "../proto/pb/message.grpc.pb.cc")
set(message_grpc_hdr "../proto/pb/message.grpc.pb.h")

#5.5编译odb的.hxx文件
#目前这个工作脚本完成

#6. 编译pb文件生成一个库
add_library(pb_library
  ${friend_proto_src}
  ${friend_proto_hdr}
  ${friend_grpc_src}
  ${friend_grpc_hdr}
  ${base_proto_src}
  ${base_proto_hdr}
   
  ${user_proto_src}
  ${user_proto_hdr}
  ${user_grpc_src}
  ${user_grpc_hdr}
  ${message_proto_src}
  ${message_proto_hdr}
  ${message_grpc_src}
  ${message_grpc_hdr}
  )

#7. 将gRPC相关的库链接到上面"编译pb文件生成的库"
target_link_libraries(pb_library
  ${_REFLECTION}
  ${_GRPC_GRPCPP}
  ${_PROTOBUF_LIBPROTOBUF})

#8.生成可执行程序friend_server,因为用到了odb，也要拿odb的源文件链接上
add_executable(friend_server "./source/friend_server.cc" "../odb/src/chat_session_member-odb.cxx" "../odb/src/chat_session-odb.cxx" "../odb/src/relation-odb.cxx" "../odb/src/friend_apply-odb.cxx")
target_link_libraries(friend_server
    pb_library
    # absl::flags
    # absl::flags_parse
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    ${_PROTOBUF_LIBPROTOBUF}
    -lgflags
    -lspdlog
    -lfmt
    # -lssl brpc相关
    # -lcrypto brpc相关
    # -lleveldb brpc相关
    -letcd-cpp-api
    -lcpprest
    -lcurl
    -lodb-mysql
    -lodb
    -lodb-boost
    #-ljsoncpp
    /usr/lib/x86_64-linux-gnu/libjsoncpp.so.19
    -lcpr
    -lelasticlient)

#9.设置一下安装路径并安装(这里设置的安装路径设置成本项目中的bin，暂时不安装在系统中，防止污染)
set(CMAKE_INSTALL_PREFIX "${CMAKE_CURRENT_SOURCE_DIR}/../")
INSTALL(TARGETS friend_server RUNTIME DESTINATION bin)


## 1. 添加cmake版本说明
#cmake_minimum_required(VERSION 3.1.3)
## 2. 声明工程名称
#project(friend_server)
#
#set(target "friend_server")
#
#set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -g")
#
## 3. 检测并生成ODB框架代码
##   1. 添加所需的proto映射代码文件名称
#set(proto_path ${CMAKE_CURRENT_SOURCE_DIR}/../proto)
#set(proto_files base.proto user.proto message.proto friend.proto)
##   2. 检测框架代码文件是否已经生成
#set(proto_hxx "")
#set(proto_cxx "")
#set(proto_srcs "")
#foreach(proto_file ${proto_files})
##   3. 如果没有生成，则预定义生成指令 -- 用于在构建项目之间先生成框架代码
#    string(REPLACE ".proto" ".pb.cc" proto_cc ${proto_file})
#    string(REPLACE ".proto" ".pb.h" proto_hh  ${proto_file})
#    if (NOT EXISTS ${CMAKE_CURRENT_BINARY_DIR}${proto_cc})
#        add_custom_command(
#            PRE_BUILD
#            COMMAND protoc
#            ARGS --cpp_out=${CMAKE_CURRENT_BINARY_DIR} -I ${proto_path} --experimental_allow_proto3_optional ${proto_path}/${proto_file}
#            DEPENDS ${proto_path}/${proto_file}
#            OUTPUT ${CMAKE_CURRENT_BINARY_DIR}/${proto_cc}
#            COMMENT "生成Protobuf框架代码文件:" ${CMAKE_CURRENT_BINARY_DIR}/${proto_cc}
#        )
#    endif()
#    list(APPEND proto_srcs ${CMAKE_CURRENT_BINARY_DIR}/${proto_cc})
#endforeach()
#
## 3. 检测并生成ODB框架代码
##   1. 添加所需的odb映射代码文件名称
#set(odb_path ${CMAKE_CURRENT_SOURCE_DIR}/../odb)
#set(odb_files chat_session_member.hxx chat_session.hxx friend_apply.hxx relation.hxx)
##   2. 检测框架代码文件是否已经生成
#set(odb_hxx "")
#set(odb_cxx "")
#set(odb_srcs "")
#foreach(odb_file ${odb_files})
##   3. 如果没有生成，则预定义生成指令 -- 用于在构建项目之间先生成框架代码
#    string(REPLACE ".hxx" "-odb.hxx" odb_hxx ${odb_file})
#    string(REPLACE ".hxx" "-odb.cxx" odb_cxx ${odb_file})
#    if (NOT EXISTS ${CMAKE_CURRENT_BINARY_DIR}${odb_cxx})
#        add_custom_command(
#            PRE_BUILD
#            COMMAND odb
#            ARGS -d mysql --std c++11 --generate-query --generate-schema --profile boost/date-time ${odb_path}/${odb_file}
#            DEPENDS ${odb_path}/${odb_file}
#            OUTPUT ${CMAKE_CURRENT_BINARY_DIR}/${odb_cxx}
#            COMMENT "生成ODB框架代码文件:" ${CMAKE_CURRENT_BINARY_DIR}/${odb_cxx}
#        )
#    endif()
##   4. 将所有生成的框架源码文件名称保存起来 student-odb.cxx classes-odb.cxx
#    list(APPEND odb_srcs ${CMAKE_CURRENT_BINARY_DIR}/${odb_cxx})
#endforeach()
#
## 4. 获取源码目录下的所有源码文件
#set(src_files "")
#aux_source_directory(${CMAKE_CURRENT_SOURCE_DIR}/source src_files)
## 5. 声明目标及依赖
#add_executable(${target} ${src_files} ${proto_srcs} ${odb_srcs})
## 7. 设置需要连接的库
#target_link_libraries(${target} -lgflags 
#    -lspdlog -lfmt -lbrpc -lssl -lcrypto 
#    -lprotobuf -lleveldb -letcd-cpp-api 
#    -lcpprest -lcurl -lodb-mysql -lodb -lodb-boost
#    /usr/lib/x86_64-linux-gnu/libjsoncpp.so.19
#    -lcpr -lelasticlient)
#
#
#set(test_client "friend_client")
#set(test_files "")
#aux_source_directory(${CMAKE_CURRENT_SOURCE_DIR}/test test_files)
#add_executable(${test_client} ${test_files} ${proto_srcs})
#target_link_libraries(${test_client} -pthread -lgtest -lgflags -lspdlog -lfmt -lbrpc -lssl -lcrypto -lprotobuf -lleveldb -letcd-cpp-api -lcpprest -lcurl /usr/lib/x86_64-linux-gnu/libjsoncpp.so.19)
#
## 6. 设置头文件默认搜索路径
#include_directories(${CMAKE_CURRENT_BINARY_DIR})
#include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../common)
#include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../odb)
#include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../third/include)
#
##8. 设置安装路径
#INSTALL(TARGETS ${target} ${test_client} RUNTIME DESTINATION bin)