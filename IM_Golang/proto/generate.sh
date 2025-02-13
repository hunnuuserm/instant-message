#!/bin/bash

# 遍历当前目录下的所有 .proto 文件
for file in *.proto; do
    # 检查是否有 .proto 文件
    if [[ -f "$file" ]]; then
        echo "Compiling $file..."
        protoc --go_out=. --go-grpc_out=. --experimental_allow_proto3_optional "$file"
        if [[ $? -ne 0 ]]; then
            echo "Error: Failed to compile $file"
            exit 1
        fi
    fi
done

echo "All .proto files compiled successfully!"
