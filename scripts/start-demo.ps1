param([switch]$SkipBuild)

$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)
$toolPath = Join-Path (Get-Location) ".tools"
$dockerPath = "C:\Program Files\Docker\Docker\resources\bin"
$env:PATH = "$toolPath;$dockerPath;$env:PATH"

function Invoke-Checked {
    param([string]$Program, [string[]]$Arguments)
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program failed with exit code $LASTEXITCODE" }
}

Invoke-Checked docker @("info", "--format", "{{.ServerVersion}}")
Invoke-Checked minikube @("start", "-p", "wikipulse", "--driver=docker", "--memory=8192", "--cpus=4", "--kubernetes-version=v1.34.0")
Invoke-Checked kubectl @("config", "use-context", "wikipulse")
$namespace = & kubectl get namespace kafka --ignore-not-found -o name
if (-not $namespace) { Invoke-Checked kubectl @("create", "namespace", "kafka") }
Invoke-Checked helm @("repo", "add", "strimzi", "https://strimzi.io/charts/")
Invoke-Checked helm @("repo", "add", "kedacore", "https://kedacore.github.io/charts")
Invoke-Checked helm @("repo", "update")
Invoke-Checked helm @("upgrade", "--install", "strimzi", "strimzi/strimzi-kafka-operator", "--namespace", "kafka", "--version", "0.49.1", "--wait", "--timeout", "10m")
Invoke-Checked helm @("upgrade", "--install", "keda", "kedacore/keda", "--namespace", "keda", "--create-namespace", "--version", "2.18.1", "--wait", "--timeout", "10m")
Invoke-Checked kubectl @("apply", "-n", "kafka", "-f", "k8s/kafka/kafka-nodepool.yaml", "-f", "k8s/kafka/kafka-cluster.yaml")
Invoke-Checked kubectl @("wait", "-n", "kafka", "kafka/wikipulse-kafka", "--for=condition=Ready", "--timeout=600s")
Invoke-Checked kubectl @("apply", "-n", "kafka", "-f", "k8s/kafka/kafka-topic.yaml")
Invoke-Checked kubectl @("wait", "-n", "kafka", "kafkatopic/wiki-edits", "--for=condition=Ready", "--timeout=180s")
if (-not $SkipBuild) { Invoke-Checked minikube @("-p", "wikipulse", "image", "build", "-t", "wikipulse:local", ".") }
Invoke-Checked helm @("upgrade", "--install", "wikipulse", "charts/wikipulse", "--namespace", "kafka", "--wait", "--timeout", "10m")
Invoke-Checked kubectl @("rollout", "restart", "deployment/consumer", "deployment/producer", "deployment/dashboard", "-n", "kafka")
foreach ($name in @("consumer", "producer", "dashboard")) {
    Invoke-Checked kubectl @("rollout", "status", "deployment/$name", "-n", "kafka", "--timeout=180s")
}
Write-Host "Open a second terminal for demo commands. Dashboard: http://127.0.0.1:8000"
Invoke-Checked kubectl @("port-forward", "-n", "kafka", "service/dashboard", "8000:8000")
