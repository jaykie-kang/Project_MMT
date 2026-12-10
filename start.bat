@echo off
rem ============================================================
rem  LAN Chat P2P - chay nhanh tren Windows (khong can build)
rem    start.bat            : chay 2 node demo tren may nay (Quan, Minh), tu mo trinh duyet
rem    start.bat TenCuaBan  : chay 1 node de chat voi may khac trong cung LAN
rem  Can: Python 3.10+ va Java 17+ trong PATH.
rem ============================================================
setlocal
cd /d "%~dp0"

set "PY="
where py >nul 2>nul && py -3 -c "import sys" >nul 2>nul && set "PY=py -3"
if not defined PY (
  python -c "import sys" >nul 2>nul && set "PY=python"
)
if not defined PY (
  echo [THIEU] Khong tim thay Python 3. Tai https://www.python.org/downloads/ va tick "Add python.exe to PATH".
  pause
  exit /b 1
)

%PY% scripts\check_env.py || (pause & exit /b 1)

echo.
echo Lan dau chay, Windows Firewall co the hoi: chon Allow cho Python, Java va p2p_transport.exe (mang Private).
echo Dong cua so cua tung node (hoac Ctrl+C trong do) de tat node.
echo.

if not "%~1"=="" (
  start "LAN Chat - %~1" cmd /k %PY% run_node.py --name "%~1"
  exit /b 0
)

start "LAN Chat - Quan" cmd /k %PY% run_node.py --name Quan --index 1
timeout /t 3 /nobreak >nul
start "LAN Chat - Minh" cmd /k %PY% run_node.py --name Minh --index 2
echo Da mo 2 node: Quan va Minh, moi node mot cua so rieng.
echo Trinh duyet se tu mo; trong giao dien chon peer ben kia de chat / gui file.
timeout /t 5 >nul
