param(
    [Parameter(Mandatory=$true)]
    [ValidateSet("status", "pause", "resume", "crash", "replay", "verify", "recording")]
    [string]$Action,
    [string]$RunId,
    [int]$Expected = 0
)

$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)
$env:PATH = "$(Join-Path (Get-Location) '.tools');$env:PATH"

function Invoke-Checked {
    param([string]$Program, [string[]]$Arguments)
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program failed with exit code $LASTEXITCODE" }
}

$context = & kubectl config current-context
if ($context -ne "wikipulse") { throw "Select the wikipulse context before running demo actions." }
switch ($Action) {
    "status" {
        Invoke-Checked kubectl @("get", "pods,deployments,hpa,scaledobjects", "-n", "kafka")
    }
    "pause" {
        Invoke-Checked kubectl @("annotate", "scaledobject", "consumer", "-n", "kafka", "autoscaling.keda.sh/paused-replicas=0", "--overwrite")
        Invoke-Checked kubectl @("wait", "scaledobject/consumer", "-n", "kafka", "--for=condition=Paused", "--timeout=60s")
        Invoke-Checked kubectl @("scale", "deployment/consumer", "-n", "kafka", "--replicas=0")
        $deadline = (Get-Date).AddSeconds(90)
        do {
            $podsJson = & kubectl get pods -n kafka -l app=consumer -o json
            if ($LASTEXITCODE -ne 0) { throw "Could not inspect consumer pods" }
            $pods = $podsJson | ConvertFrom-Json
            if ($pods.items.Count -eq 0) { break }
            Start-Sleep -Seconds 1
        } while ((Get-Date) -lt $deadline)
        if ($pods.items.Count -ne 0) { throw "Consumers have not stopped after 90 seconds." }
        Write-Host "Consumers stopped. Kafka can now accumulate incoming edits."
    }
    "resume" {
        Invoke-Checked kubectl @("annotate", "scaledobject", "consumer", "-n", "kafka", "autoscaling.keda.sh/paused-replicas-")
        Invoke-Checked kubectl @("scale", "deployment/consumer", "-n", "kafka", "--replicas=1")
        Invoke-Checked kubectl @("rollout", "status", "deployment/consumer", "-n", "kafka", "--timeout=180s")
        Write-Host "Consumers resumed. KEDA controls autoscaling again."
    }
    "crash" {
        Invoke-Checked kubectl @("delete", "pods", "-l", "app=consumer", "-n", "kafka", "--grace-period=0", "--force")
    }
    "recording" {
        Invoke-Checked kubectl @("exec", "-n", "kafka", "deployment/producer", "--", "wc", "-l", "/data/edits.jsonl")
    }
    "replay" {
        $job = "replay-" + (Get-Date -Format "MMddHHmmss")
        $manifest = @"
apiVersion: batch/v1
kind: Job
metadata:
  name: $job
  namespace: kafka
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: replay
          image: wikipulse:local
          imagePullPolicy: IfNotPresent
          command: [python, replay.py, /data/edits.jsonl, --speed, "20", --repeat, "3", --limit, "1000"]
          envFrom:
            - configMapRef:
                name: wikipulse-config
          volumeMounts:
            - name: recordings
              mountPath: /data
              readOnly: true
      volumes:
        - name: recordings
          persistentVolumeClaim:
            claimName: wikipulse-recordings
"@
        $manifest | kubectl apply -f -
        if ($LASTEXITCODE -ne 0) { throw "Could not create replay Job" }
        $deadline = (Get-Date).AddSeconds(120)
        do {
            $pod = & kubectl get pods -n kafka -l "job-name=$job" -o name
            if ($LASTEXITCODE -ne 0) { throw "Could not inspect replay pods" }
            if ($pod) { break }
            Start-Sleep -Seconds 1
        } while ((Get-Date) -lt $deadline)
        if (-not $pod) { throw "Replay Job did not create a Pod within 120 seconds." }
        do {
            $phase = & kubectl get pods -n kafka -l "job-name=$job" -o "jsonpath={.items[0].status.phase}"
            if ($LASTEXITCODE -ne 0) { throw "Could not inspect replay Pod state" }
            if ($phase -in @("Running", "Succeeded", "Failed")) { break }
            Start-Sleep -Seconds 1
        } while ((Get-Date) -lt $deadline)
        if ($phase -notin @("Running", "Succeeded", "Failed")) { throw "Replay container did not start within 120 seconds." }
        Invoke-Checked kubectl @("logs", "-f", "job/$job", "-n", "kafka", "--pod-running-timeout=120s")
        Invoke-Checked kubectl @("wait", "-n", "kafka", "--for=condition=Complete", "job/$job", "--timeout=600s")
    }
    "verify" {
        if (-not $RunId -or $Expected -lt 1) { throw "Supply -RunId and a positive -Expected from the replay output." }
        Invoke-Checked kubectl @("exec", "-n", "kafka", "deployment/dashboard", "--", "python", "verify.py", "--run", $RunId, "--expected", "$Expected")
    }
}
