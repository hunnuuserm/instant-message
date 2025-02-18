#!/bin/bash

# 创建src和sql目录，如果它们不存在的话
mkdir -p src
mkdir -p sql

# 遍历当前目录中的所有.hxx文件
for file in *.hxx; do
    if [ -f "$file" ]; then
        # 获取文件名（不带扩展名）
        filename=$(basename "$file" .hxx)

        # 使用odb命令编译文件
        odb -d mysql --std c++11 --generate-query --generate-schema --profile boost/date-time "$file"

        # 移动生成的文件到src目录
        mv "$filename-odb.cxx" src/
        mv "$filename-odb.hxx" src/
        mv "$filename-odb.ixx" src/

        # 移动生成的.sql文件到sql目录
        mv "$filename.sql" sql/
    fi
done

echo "编译完成！"
