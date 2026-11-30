# Start or stop the portable local MySQL used by this project (localhost:3307 only).
#   powershell -File scripts\mysql_local.ps1 start
#   powershell -File scripts\mysql_local.ps1 stop
# Optional helper for a portable MySQL 8 unzipped under <tools>\mysql-8.4.13-winx64 (data in <tools>\mysql-data).
# <tools> defaults to $HOME\nosql_tools; set the NOSQL_TOOLS environment variable to use another folder.
# Keep the MySQL binaries and data OUTSIDE OneDrive.
param([Parameter(Mandatory = $true)][ValidateSet("start", "stop", "status")][string]$Action)

$tools = if ($env:NOSQL_TOOLS) { $env:NOSQL_TOOLS } else { Join-Path $HOME "nosql_tools" }
$base  = "$tools\mysql-8.4.13-winx64"
$data  = "$tools\mysql-data"

function Test-Up { (Test-NetConnection -ComputerName 127.0.0.1 -Port 3307 -WarningAction SilentlyContinue).TcpTestSucceeded }

switch ($Action) {
    "start" {
        if (Test-Up) { "MySQL already running on 127.0.0.1:3307"; break }
        Start-Process -FilePath "$base\bin\mysqld.exe" `
            -ArgumentList "--basedir=`"$base`"", "--datadir=`"$data`"", "--port=3307", "--bind-address=127.0.0.1", "--mysqlx=OFF", "--console" `
            -WindowStyle Hidden -RedirectStandardError "$tools\mysqld.err.log" -RedirectStandardOutput "$tools\mysqld.out.log"
        Start-Sleep -Seconds 10
        if (Test-Up) { "MySQL started on 127.0.0.1:3307" } else { "MySQL did not start - see $tools\mysqld.err.log" }
    }
    "stop" {
        # reads the password from the project's .env (MYSQL_PASSWORD) - the root and etl passwords are the same locally
        $envFile = Join-Path (Split-Path $PSScriptRoot -Parent) ".env"
        $pw = (Get-Content $envFile | Where-Object { $_ -like "MYSQL_PASSWORD=*" }) -replace "^MYSQL_PASSWORD=", ""
        & "$base\bin\mysqladmin.exe" -u root -h 127.0.0.1 -P 3307 "--password=$pw" shutdown
        "MySQL stopped"
    }
    "status" { if (Test-Up) { "MySQL is running on 127.0.0.1:3307" } else { "MySQL is NOT running" } }
}
