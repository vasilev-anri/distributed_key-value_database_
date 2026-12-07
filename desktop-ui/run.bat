@echo off
cd /d "%~dp0"
where java >nul 2>&1
if errorlevel 1 (
    echo Java was not found. Install Java 17 or newer, then open this file again.
    pause
    exit /b 1
)
if not exist "build\libs\kv-console.jar" (
    echo Building KV Console. The first build needs an internet connection and JDK 17 or newer.
    call gradlew.bat fatJar
    if errorlevel 1 (
        pause
        exit /b 1
    )
)
java -jar "build\libs\kv-console.jar" %*
if errorlevel 1 pause
