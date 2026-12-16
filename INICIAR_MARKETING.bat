@echo off
setlocal
cd /d "%~dp0" || exit /b 1
title Makropetrol - Marketing
if not exist "Marketing.py" goto :incomplete
if not exist "requirements.txt" goto :incomplete
set "PYAPP=.venv\Scripts\python.exe"
if exist "%PYAPP%" goto :packages
echo Creando el entorno de Marketing...
py -3.12 -c "import sys" >nul 2>&1
if not errorlevel 1 (
    py -3.12 -m venv .venv
    goto :packages
)
py -3 -c "import sys; sys.exit(0 if (3,10) <= sys.version_info[:2] <= (3,13) else 1)" >nul 2>&1
if not errorlevel 1 (
    py -3 -m venv .venv
    goto :packages
)
python -c "import sys; sys.exit(0 if (3,10) <= sys.version_info[:2] <= (3,13) else 1)" >nul 2>&1
if errorlevel 1 goto :pythonmissing
python -m venv .venv
:packages
if not exist "%PYAPP%" goto :pythonmissing
if not exist ".venv\instalado.txt" goto :install
fc /b "requirements.txt" ".venv\instalado.txt" >nul 2>&1
if errorlevel 1 goto :install
"%PYAPP%" -c "import streamlit, openpyxl, PIL, xlsxwriter, reportlab" >nul 2>&1
if not errorlevel 1 goto :launch
:install
echo Instalando las librerias en la carpeta .venv de Marketing...
"%PYAPP%" -m pip install --disable-pip-version-check -r "requirements.txt"
if errorlevel 1 goto :failed
"%PYAPP%" -m pip check
if errorlevel 1 goto :failed
copy /y "requirements.txt" ".venv\instalado.txt" >nul
:launch
echo Abriendo el inventario compartido. Deja esta ventana abierta mientras lo usas.
"%PYAPP%" "Marketing.py"
if errorlevel 1 goto :failed
exit /b 0
:incomplete
echo Extrae todo el ZIP en una carpeta antes de iniciar.
goto :failed
:pythonmissing
echo Instala Python 3.12 para Windows con el lanzador py y vuelve a abrir este archivo.
:failed
echo Si necesitas ayuda, conserva el mensaje anterior.
pause
exit /b 1
