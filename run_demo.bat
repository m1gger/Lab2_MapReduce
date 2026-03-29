@echo off
chcp 65001 >nul
echo ======================================
echo  Map-Reduce Demo Launcher
echo ======================================
echo 5 windows will open:
echo   1. Master Server  (port 5000)
echo   2. Worker Map-1
echo   3. Worker Map-2
echo   4. Worker Reduce-1
echo   5. Client (sample_text.txt, 4 chunks)
echo.
echo Wait ~3 sec after Master starts before Workers connect.
echo.
pause

cd /d "%~dp0"

start "Master Server"   cmd /k "dotnet run --project src\MasterServer -- 5000"
timeout /t 3 /nobreak >nul

start "Worker Map-1"    cmd /k "dotnet run --project src\Worker -- Map    http://localhost:5000 worker-map-1"
start "Worker Map-2"    cmd /k "dotnet run --project src\Worker -- Map    http://localhost:5000 worker-map-2"
start "Worker Reduce-1" cmd /k "dotnet run --project src\Worker -- Reduce http://localhost:5000 worker-reduce-1"
timeout /t 3 /nobreak >nul

start "Client"          cmd /k "dotnet run --project src\Client -- sample_text.txt http://localhost:5000 4 client.log"

echo.
echo All processes started. Check the Client window for results.
