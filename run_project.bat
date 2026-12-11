@echo off
cd /d "%~dp0"
set "SPARK_HOME=%~dp0.venv\Lib\site-packages\pyspark"
set "PYSPARK_PYTHON=%~dp0.venv\Scripts\python.exe"
set "PYSPARK_DRIVER_PYTHON=%PYSPARK_PYTHON%"
set "PATH=%~dp0.venv\Scripts;%JAVA_HOME%\bin;%PATH%"


echo Starting Backend Server...
cd backend
start "Backend Server" "%PYSPARK_PYTHON%" -m uvicorn main:app --host 127.0.0.1 --port 8000
cd ..

echo Opening Frontend...
start "" "%~dp0frontend\index.html"

echo Project is running!
pause
