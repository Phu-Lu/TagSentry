@echo off
rem Puts a TagSentry icon on the desktop. Run it again if you move this folder.
set "TS=%~dp0"
powershell -NoProfile -Command "$s=(New-Object -ComObject WScript.Shell).CreateShortcut([Environment]::GetFolderPath('Desktop')+'\TagSentry.lnk'); $s.TargetPath=$env:TS+'TagSentry.bat'; $s.WorkingDirectory=$env:TS; $s.IconLocation=$env:TS+'tagsentry.ico'; $s.WindowStyle=7; $s.Description='Start TagSentry'; $s.Save()"
if errorlevel 1 (
  echo The icon could not be made.
  pause
  exit /b 1
)
echo Done: the TagSentry icon is on the desktop.
timeout /t 3 >nul 2>&1
exit /b 0
