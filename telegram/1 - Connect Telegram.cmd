@echo off
title Connect Telegram
"%LOCALAPPDATA%\polymarket-tracker\venv\Scripts\python.exe" "%~dp0telegram_link.py" connect
echo.
pause
