#!/bin/bash

if [ "$NODE_TYPE" = "namenode" ]; then
    if [ ! -d "/hadoop/dfs/name/current" ]; then
        echo ">>> Formatage du NameNode..."
        hdfs namenode -format -force -nonInteractive
    fi
    echo ">>> Démarrage du NameNode..."
    hdfs namenode

elif [ "$NODE_TYPE" = "datanode" ]; then
    echo ">>> Démarrage du DataNode..."
    hdfs datanode

elif [ "$NODE_TYPE" = "resourcemanager" ]; then
    echo ">>> Démarrage du ResourceManager..."
    yarn resourcemanager

elif [ "$NODE_TYPE" = "nodemanager" ]; then
    echo ">>> Démarrage du NodeManager..."
    yarn nodemanager

elif [ "$NODE_TYPE" = "historyserver" ]; then
    echo ">>> Démarrage du HistoryServer..."
    mapred historyserver

else
    echo "NODE_TYPE non défini !"
    exit 1
fi