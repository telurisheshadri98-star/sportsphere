@echo off
title SportSphere - Local Server & Public Mobile Link
cd /d "%~dp0"
echo Starting SportSphere Flask server on http://127.0.0.1:5000 ...
start "SportSphere Flask" cmd /k ".\.venv\Scripts\python.exe app.py"
timeout /t 2 /nobreak >nul
echo Opening public HTTPS link for mobile phones...
echo Copy the https://...lhr.life link shown below and open it on any phone!
ssh.exe -T -o StrictHostKeyChecking=no -o UserKnownHostsFile=NUL -o ServerAliveInterval=30 -R 80:127.0.0.1:5000 nokey@localhost.run
pause
