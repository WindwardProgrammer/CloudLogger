<#
.SYNOPSIS
    Creates all certs needed to run the demo.

.DESCRIPTION
    reates both CAs, the server's cert, a person's cert (user) and a device's
    cert (test_device) in secrets/. Stops without changing anything if the CAs exist.
    Use certs.ps1 to create more certs.
#>

$ErrorActionPreference = 'Stop'

function Read-NewPassword([string]$Prompt) {
    $password = [Net.NetworkCredential]::new('', (Read-Host $Prompt -AsSecureString)).Password
    $again = [Net.NetworkCredential]::new('', (Read-Host "$Prompt (again)" -AsSecureString)).Password
    if ($password -cne $again) {
        throw "The passwords don't match."
    }
    if ($password.Length -lt 4) {
        throw 'The password needs at least 4 characters.'
    }
    $password
}

$certs = Join-Path $PSScriptRoot 'certs.ps1'

# certs.ps1 reads the passwords from here, instead of asking again for every cert.
try {
    $env:CA_PASSWORD = Read-NewPassword 'New CA password' #pragma: allowlist secret
    $env:P12_PASSWORD = Read-NewPassword 'New password for user.p12' #pragma: allowlist secret

    & $certs init
    & $certs server
    & $certs person user
    & $certs device test_device
}
finally {
    $env:CA_PASSWORD = $null
    $env:P12_PASSWORD = $null
}
