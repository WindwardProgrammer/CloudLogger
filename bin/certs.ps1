<#
.SYNOPSIS
    Creates this project's two CAs and the certs they sign, in secrets/ (ignored by git).

.DESCRIPTION
    Never overwrites a file: to replace a cert, delete its files first. Can be run from any
    folder. Needs openssl, which comes with Git for Windows.

    secrets/ca/     CA keys, people's and devices' certs. Never mount this in a container.
    secrets/certs/  What the server needs: its cert and key, and the public CA certs.

    Passwords are asked for, unless the environment variables CA_PASSWORD / P12_PASSWORD
    are set.

.PARAMETER Command
    init    Both CAs (once).
    server  Cert for nginx and mosquitto.
    person  Cert for someone who uses the web services.
    device  Cert for a system.

.PARAMETER Name
    For person: their name. For device: the system ID.

.PARAMETER ServerNames
    For server: the names and addresses in the cert. Replaces the default list.

.EXAMPLE
    .\bin\certs.ps1 init

.EXAMPLE
    .\bin\certs.ps1 server

.EXAMPLE
    .\bin\certs.ps1 server -ServerNames 'DNS:mqtt.example.com', 'IP:192.168.0.74'

.EXAMPLE
    .\bin\certs.ps1 person morgan

.EXAMPLE
    .\bin\certs.ps1 device sys-001
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory, Position = 0)]
    [ValidateSet('init', 'server', 'person', 'device')]
    [string]$Command,

    [Parameter(Position = 1)]
    [string]$Name,

    [string[]]$ServerNames = @(
        'DNS:users.foreman.localhost'
        'DNS:grafana.foreman.localhost'
        'DNS:influx.foreman.localhost'
        'DNS:mqtt.foreman.localhost'
        'DNS:localhost'
    )
)

$ErrorActionPreference = 'Stop'
$InformationPreference = 'Continue'

$SecretsDir = Join-Path (Split-Path -Parent $PSScriptRoot) 'secrets'
$CaDir = Join-Path $SecretsDir 'ca'
$ServerDir = Join-Path $SecretsDir 'certs'
$NewKey = '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256'


function Find-OpenSsl {
    $found = Get-Command openssl -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($found) {
        return $found.Source
    }
    # Git for Windows has it, but doesn't always add it to PATH.
    if ($env:ProgramFiles) {
        $bundled = Join-Path $env:ProgramFiles 'Git\usr\bin\openssl.exe'
        if (Test-Path -LiteralPath $bundled) {
            return $bundled
        }
    }
    throw 'openssl was not found. Install Git for Windows, or add openssl to PATH.'
}

function Invoke-OpenSsl {
    # Runs openssl quietly; throws with its output if it fails.
    param(
        [Parameter(Mandatory)][string[]]$Arguments
    )
    # openssl reports progress on stderr, which PowerShell 5.1 would treat as an error.
    $ErrorActionPreference = 'Continue'
    $output = & $OpenSsl @Arguments 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0) {
        throw "openssl failed:`n$output"
    }
}

function Assert-NotExist {
    param(
        [Parameter(Mandatory)][string]$Path
    )
    if (Test-Path -LiteralPath $Path) {
        throw "$Path already exists; nothing was changed."
    }
}

function Read-Password {
    # Asks for the password, unless $Current is set. -New asks twice, to catch typos.
    param(
        [Parameter(Mandatory)][string]$Prompt,
        [string]$Current,
        [switch]$New
    )
    $password = $Current
    if (-not $password) {
        $password = [Net.NetworkCredential]::new('', (Read-Host $Prompt -AsSecureString)).Password
        if ($New) {
            $again = [Net.NetworkCredential]::new('', (Read-Host "$Prompt (again)" -AsSecureString)).Password
            if ($password -cne $again) {
                throw "The passwords don't match."
            }
        }
    }
    if ($password.Length -lt 4) {
        throw 'The password needs at least 4 characters.' # openssl's minimum
    }
    $password
}

function New-CertAuthority {
    param(
        [Parameter(Mandatory)][string]$FileName,
        [Parameter(Mandatory)][string]$CommonName
    )
    $path = Join-Path $CaDir $FileName
    Invoke-OpenSsl (@('req', '-x509') + $NewKey + @(
            '-days', '3650', '-subj', "/CN=$CommonName", '-passout', 'env:CA_PASSWORD'
            '-addext', 'keyUsage=critical,keyCertSign,cRLSign'
            '-keyout', "$path.key", '-out', "$path.crt"))
    Write-Information "  written: $path.crt and .key"
}

function New-SignedCert {
    # Writes $Path.crt and $Path.key, signed by the given CA.
    param(
        [Parameter(Mandatory)][string]$Authority,
        [Parameter(Mandatory)][string]$Path,
        [Parameter(Mandatory)][string]$CommonName,
        [Parameter(Mandatory)][string[]]$Extensions
    )
    $ca = Join-Path $CaDir $Authority
    New-Item -Path (Split-Path -Parent $Path) -ItemType Directory -Force | Out-Null
    $done = $false
    try {
        Invoke-OpenSsl (@('req') + $NewKey + @(
                '-nodes', '-subj', "/CN=$CommonName", '-keyout', "$Path.key", '-out', "$Path.csr"))
        Set-Content -LiteralPath "$Path.ext" -Encoding Ascii -Value (
            @('basicConstraints=critical,CA:FALSE') + $Extensions)
        Invoke-OpenSsl @(
            'x509', '-req', '-in', "$Path.csr", '-CA', "$ca.crt", '-CAkey', "$ca.key"
            '-passin', 'env:CA_PASSWORD', '-set_serial', "0x$([guid]::NewGuid().ToString('N'))"
            '-days', '365', '-extfile', "$Path.ext", '-out', "$Path.crt")
        $done = $true
    }
    catch {
        throw "Creating the cert failed. Wrong CA password?`n$_"
    }
    finally {
        $leftovers = @("$Path.csr", "$Path.ext")
        if (-not $done) {
            $leftovers += "$Path.key", "$Path.crt"
        }
        Remove-Item -LiteralPath $leftovers -Force -ErrorAction SilentlyContinue
    }
    Write-Information "  written: $Path.crt and .key"
}


# A device's name becomes part of its MQTT topic, so no "/", "+" or "#".
if ($Command -in 'person', 'device' -and $Name -notmatch '^[A-Za-z0-9_-]{1,64}\z') {
    throw "Usage: certs.ps1 $Command <name>   (1-64 letters, digits, - or _)"
}
if ($Command -ne 'init' -and -not (Test-Path -LiteralPath (Join-Path $CaDir 'device-ca.crt'))) {
    throw 'There are no CAs yet. Run first: .\bin\certs.ps1 init'
}
$OpenSsl = Find-OpenSsl

# openssl reads the passwords from the environment, so they don't show up in its command
# line. Put back afterwards: changes to $env: would outlive this script.
$oldCaPassword = $env:CA_PASSWORD
$oldP12Password = $env:P12_PASSWORD
try {
    switch ($Command) {
        'init' {
            Assert-NotExist (Join-Path $CaDir 'foreman-ca.key')
            Assert-NotExist (Join-Path $CaDir 'device-ca.key')
            $env:CA_PASSWORD = Read-Password 'New CA password' -Current $env:CA_PASSWORD -New #pragma: allowlist secret
            New-Item -Path $CaDir -ItemType Directory -Force | Out-Null
            New-CertAuthority -FileName 'foreman-ca' -CommonName 'Foreman CA'
            New-CertAuthority -FileName 'device-ca' -CommonName 'Foreman Device CA'
        }
        'server' {
            $path = Join-Path $ServerDir 'server'
            Assert-NotExist "$path.key"
            $env:CA_PASSWORD = Read-Password 'CA password' -Current $env:CA_PASSWORD #pragma: allowlist secret
            New-SignedCert -Authority 'foreman-ca' -Path $path -CommonName 'foreman-server' -Extensions @(
                'extendedKeyUsage=serverAuth'
                "subjectAltName=$($ServerNames -join ',')")
            foreach ($ca in 'foreman-ca.crt', 'device-ca.crt') {
                Copy-Item -LiteralPath (Join-Path $CaDir $ca) -Destination $ServerDir -Force
                Write-Information "  written: $(Join-Path $ServerDir $ca)"
            }
        }
        'person' {
            $path = Join-Path (Join-Path $CaDir 'people') $Name
            Assert-NotExist "$path.key"
            $env:CA_PASSWORD = Read-Password 'CA password' -Current $env:CA_PASSWORD #pragma: allowlist secret
            $env:P12_PASSWORD = Read-Password "New password for $Name.p12" -Current $env:P12_PASSWORD -New #pragma: allowlist secret
            New-SignedCert -Authority 'foreman-ca' -Path $path -CommonName $Name -Extensions 'extendedKeyUsage=clientAuth'
            Invoke-OpenSsl @(
                'pkcs12', '-export', '-inkey', "$path.key", '-in', "$path.crt", '-name', $Name
                '-passout', 'env:P12_PASSWORD', '-out', "$path.p12")
            Write-Information "  written: $path.p12 (to import in Windows or a browser)"
        }
        'device' {
            $path = Join-Path (Join-Path $CaDir 'devices') $Name
            Assert-NotExist "$path.key"
            $env:CA_PASSWORD = Read-Password 'CA password' -Current $env:CA_PASSWORD #pragma: allowlist secret
            New-SignedCert -Authority 'device-ca' -Path $path -CommonName $Name -Extensions 'extendedKeyUsage=clientAuth'
        }
    }
}
finally {
    $env:CA_PASSWORD = $oldCaPassword
    $env:P12_PASSWORD = $oldP12Password
}
