@echo off
title DFS Server (VFS / Metadata Manager & HDFS Master)
echo =========================================================================
echo   STARTING DFS SERVER (VFS + NFS RPC + HDFS MASTER)
echo =========================================================================
python server.py 8888
pause
