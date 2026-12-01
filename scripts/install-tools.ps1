$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)
$ProgressPreference = "SilentlyContinue"
New-Item -ItemType Directory -Force .tools | Out-Null

function Get-VerifiedFile {
    param([string]$Url, [string]$ChecksumUrl, [string]$Destination)
    Invoke-WebRequest $Url -OutFile $Destination
    $checksum = (Invoke-WebRequest $ChecksumUrl).Content
    if ($checksum -is [byte[]]) { $checksum = [Text.Encoding]::UTF8.GetString($checksum) }
    $expected = ([string]$checksum).Trim().Split(' ')[0]
    if ((Get-FileHash $Destination -Algorithm SHA256).Hash -ne $expected) {
        throw "Checksum verification failed for $Destination"
    }
}

Get-VerifiedFile "https://storage.googleapis.com/minikube/releases/v1.37.0/minikube-windows-amd64.exe" "https://storage.googleapis.com/minikube/releases/v1.37.0/minikube-windows-amd64.exe.sha256" ".tools/minikube.exe"
Get-VerifiedFile "https://dl.k8s.io/release/v1.34.0/bin/windows/amd64/kubectl.exe" "https://dl.k8s.io/release/v1.34.0/bin/windows/amd64/kubectl.exe.sha256" ".tools/kubectl.exe"
Get-VerifiedFile "https://get.helm.sh/helm-v3.19.0-windows-amd64.zip" "https://get.helm.sh/helm-v3.19.0-windows-amd64.zip.sha256sum" ".tools/helm.zip"
Expand-Archive -LiteralPath .tools/helm.zip -DestinationPath .tools -Force
Copy-Item .tools/windows-amd64/helm.exe .tools/helm.exe
