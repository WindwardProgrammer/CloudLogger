<#
.SYNOPSIS
    Creates the default secrets and .env files for each module.

.DESCRIPTION
    Files that already exist are left alone unless -Force is set. Can be run from any folder.

    Postgres and InfluxDB only read these credentials when their volumes are first created.
    After using -Force on a project that has already run, the old volumes will reject the
    new credentials.

.PARAMETER Force
    Overwrite existing secrets and .env files.

.EXAMPLE
    .\bin\init_secrets.ps1

.EXAMPLE
    .\bin\init_secrets.ps1 -Force
#>
[CmdletBinding()]
param(
    [switch]$Force
)

$ErrorActionPreference = 'Stop'
$InformationPreference = 'Continue'

$RepoRoot = Split-Path -Parent $PSScriptRoot


function Get-RandomHex {
    # 32 hex characters from the cryptographic random number generator.
    $bytes = New-Object byte[] 16
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $rng.GetBytes($bytes)
    }
    finally {
        $rng.Dispose()
    }
    -join ($bytes | ForEach-Object { $_.ToString('x2') })
}

function Test-ShouldWrite {
    # True if the file is missing, or -Force is set.
    param(
        [Parameter(Mandatory)][string]$Path
    )
    if ((Test-Path -LiteralPath $Path) -and -not $Force) {
        Write-Information "  exists, skipped: $Path"
        return $false
    }
    return $true
}

function Write-NewFile {
    # Writes the text exactly as given. -NoNewline matters: Set-Content would otherwise add
    # \r\n, and the \r would become part of the secret inside the Linux containers.
    param(
        [Parameter(Mandatory)][string]$Path,
        [Parameter(Mandatory)][string]$Value
    )
    New-Item -Path (Split-Path -Parent $Path) -ItemType Directory -Force | Out-Null
    Set-Content -LiteralPath $Path -Value $Value -NoNewline -Encoding Ascii
    Write-Information "  written: $Path"
}

function Read-Secret {
    param(
        [Parameter(Mandatory)][string]$Path
    )
    $value = Get-Content -LiteralPath $Path -Raw
    if ([string]::IsNullOrWhiteSpace($value)) {
        throw "$Path is empty. Delete it, then run this script again."
    }
    $value.Trim()
}

function Initialize-PostgresModule {
    # Creates secrets/postgres_user, secrets/postgres_password and a .env that matches them.
    param(
        [Parameter(Mandatory)][string]$Module,
        [Parameter(Mandatory)][string]$DbHost,
        [string[]]$ExtraEnv = @()
    )
    Write-Information "$Module"
    $userPath = Join-Path $RepoRoot "$Module\secrets\postgres_user"
    $passwordPath = Join-Path $RepoRoot "$Module\secrets\postgres_password"
    $envPath = Join-Path $RepoRoot "$Module\.env"

    $secretsChanged = $false
    if (Test-ShouldWrite $userPath) {
        Write-NewFile -Path $userPath -Value "user_$(Get-RandomHex)"
        $secretsChanged = $true
    }
    if (Test-ShouldWrite $passwordPath) {
        Write-NewFile -Path $passwordPath -Value (Get-RandomHex)
        $secretsChanged = $true
    }

    if (Test-ShouldWrite $envPath) {
        # Read the files back, so that a new .env also matches secrets that were kept.
        $dbUser = [uri]::EscapeDataString((Read-Secret $userPath))
        $dbPassword = [uri]::EscapeDataString((Read-Secret $passwordPath))
        $lines = @(
            'DB_BACKEND = postgres'
            "DATABASE_URL = postgresql+psycopg://${dbUser}:${dbPassword}@${DbHost}:5432/postgres"
            'CONTAINER_ENV = DEV'
        ) + $ExtraEnv
        Write-NewFile -Path $envPath -Value (($lines -join "`n") + "`n")
    }
    elseif ($secretsChanged) {
        Write-Warning "$envPath was kept, but a secret it depends on is new. Update its DATABASE_URL to match $Module\secrets."
    }
}

function Initialize-InfluxModule {
    Write-Information 'Influx'
    $secretsDir = Join-Path $RepoRoot 'Influx\secrets'
    foreach ($name in 'username', 'password', 'token') {
        $path = Join-Path $secretsDir ".env.influxdb2-admin-$name"
        if (Test-ShouldWrite $path) {
            Write-NewFile -Path $path -Value (Get-RandomHex)
        }
    }

    # No credentials in this one: the consumer reads the token from the docker secret.
    $envPath = Join-Path $RepoRoot 'Influx\.env'
    if (Test-ShouldWrite $envPath) {
        Copy-Item -LiteralPath (Join-Path $RepoRoot 'Influx\.env.example') -Destination $envPath -Force
        Write-Information "  written: $envPath"
    }
}


Initialize-PostgresModule -Module 'db' -DbHost 'postgres'
Initialize-PostgresModule -Module 'notifier' -DbHost 'notifier-postgres'
# The connector needs its own Kafka client id; the default is the same as db's.
Initialize-PostgresModule -Module 'MQTT_Connector' -DbHost 'mqtt-postgres' -ExtraEnv 'KAFKA_CLIENT_ID = mqtt_connector_kafka_relay'
Initialize-InfluxModule

if ($Force) {
    Write-Warning 'Credentials were replaced. Existing Postgres and InfluxDB volumes still use the old ones.'
}
