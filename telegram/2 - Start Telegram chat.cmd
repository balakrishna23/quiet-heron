@echo off
title Telegram chat with Claude - keep this window open
set "TELEGRAM_STATE_DIR=%LOCALAPPDATA%\polymarket-tracker\telegram"
if not exist "%TELEGRAM_STATE_DIR%\access.json" (echo Please run "1 - Connect Telegram" first. & pause & exit /b 1)
set "PATH=%USERPROFILE%\.local\bin;%LOCALAPPDATA%\Microsoft\WinGet\Packages\Oven-sh.Bun_Microsoft.Winget.Source_8wekyb3d8bbwe\bun-windows-x64;%PATH%"
cd /d "%~dp0.."
claude --channels plugin:telegram@claude-plugins-official --settings "%~dp0chat-settings.json" --append-system-prompt-file "%~dp0chat-instructions.md"
pause
