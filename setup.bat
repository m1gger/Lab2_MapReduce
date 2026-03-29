@echo off
chcp 65001 >nul
echo ======================================
echo  Creating solution Lab2_MapReduce
echo ======================================

cd /d "%~dp0"

dotnet new sln -n Lab2_MapReduce --force
dotnet sln Lab2_MapReduce.sln add src\Shared\Shared.csproj
dotnet sln Lab2_MapReduce.sln add src\MasterServer\MasterServer.csproj
dotnet sln Lab2_MapReduce.sln add src\Worker\Worker.csproj
dotnet sln Lab2_MapReduce.sln add src\Client\Client.csproj

echo.
echo Building solution...
dotnet build Lab2_MapReduce.sln

echo.
echo Done! Run run_demo.bat to start the demo.
pause
