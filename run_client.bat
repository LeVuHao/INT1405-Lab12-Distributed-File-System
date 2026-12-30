@echo off
title DFS Client Interactive CLI
set /p client_id=Enter Client ID (Default CLIENT_1): 
if "%client_id%"=="" set client_id=CLIENT_1
python client.py --id %client_id%
pause
