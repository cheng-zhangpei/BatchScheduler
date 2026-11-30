param(
    [string]$Go = "go",
    [string]$BenchTime = "1s",
    [int]$Repetitions = 5,
    [int]$CPUs = 4,
    [string]$BaselineRevision = "65a0e33",
    [string[]]$Modes = @("Mutex", "NodeLatch"),
    [switch]$Race
)

# The historical global-lock cache and the current node-latch cache execute the
# same benchmark. Go overlays supply the old sources without changing the checkout.
$ErrorActionPreference = "Stop"
$repo = Split-Path $PSScriptRoot -Parent
$output = Join-Path $repo (".batchscheduler/lock-benchmark/" + (Get-Date -Format "yyyyMMdd-HHmmss"))
New-Item -ItemType Directory -Path $output -Force | Out-Null
$package = "src/scheduler/resourcecache"
$builds = @{}
Push-Location $repo
try {
    & $Go version | Set-Content (Join-Path $output "environment.txt")
    "GOMAXPROCS=$CPUs; repetitions=$Repetitions; benchtime=$BenchTime; race=$Race; baseline=$BaselineRevision; modes=$Modes" | Add-Content (Join-Path $output "environment.txt")
    Get-CimInstance Win32_Processor | Select-Object Name, NumberOfCores, NumberOfLogicalProcessors | Out-String | Add-Content (Join-Path $output "environment.txt")
    $baseline = @{}
    $paths = & git ls-tree -r --name-only $BaselineRevision -- $package
    if ($LASTEXITCODE -ne 0) { throw "Cannot read baseline revision" }
    foreach ($path in $paths) {
        if (-not $path.EndsWith(".go")) { continue }
        $lines = & git show "$($BaselineRevision):$path"
        if ($LASTEXITCODE -ne 0) { throw "Cannot read baseline file: $path" }
        $baseline[(Join-Path $repo $path)] = ($lines -join "`n") + "`n"
    }
    foreach ($mode in $Modes) {
        if ($mode -notin @("Mutex", "RWMutex", "NodeLatch")) { throw "Unknown mode: $mode" }
        $binary = Join-Path $output "$mode.test.exe"
        $arguments = @("test", "-p", "2", "-c", "-o", $binary)
        if ($Race) { $arguments += "-race" }
        if ($mode -ne "NodeLatch") {
            $copies = Join-Path $output $mode
            New-Item -ItemType Directory -Force -Path $copies | Out-Null
            $replace = @{}
            foreach ($original in $baseline.Keys) {
                $copy = Join-Path $copies (Split-Path $original -Leaf)
                $source = $baseline[$original]
                if ($mode -eq "Mutex") {
                    $source = $source.Replace("sync.RWMutex", "sync.Mutex").Replace(".RLock()", ".Lock()").Replace(".RUnlock()", ".Unlock()")
                }
                [IO.File]::WriteAllText($copy, $source, [Text.UTF8Encoding]::new($false))
                $replace[$original] = $copy
            }
            # Hide files introduced with the latch, including its internal tests.
            # Keep the same public-API workload benchmark in both builds.
            foreach ($file in Get-ChildItem (Join-Path $repo $package) -Filter *.go) {
                if (-not $baseline.ContainsKey($file.FullName) -and $file.Name -ne "lock_benchmark_test.go") {
                    $replace[$file.FullName] = ""
                }
            }
            $overlay = Join-Path $copies "overlay.json"
            @{ Replace = $replace } | ConvertTo-Json | Set-Content -LiteralPath $overlay -Encoding utf8
            $arguments += "-overlay=$overlay"
        }
        $arguments += "./$package"
        Write-Host "Building $mode (race=$Race)"
        & $Go @arguments
        if ($LASTEXITCODE -ne 0) { throw "Build failed: $mode" }
        $builds[$mode] = $binary
    }
    for ($round = 0; $round -lt $Repetitions; $round++) {
        $order = @($Modes)
        if ($round % 2 -eq 1) { [array]::Reverse($order) }
        foreach ($mode in $order) {
            Write-Host "Round $($round + 1)/$Repetitions : $mode"
            $log = Join-Path $output "$mode.txt"
            "Round $($round + 1)" | Add-Content $log
            & $builds[$mode] '-test.run=^$' '-test.bench=^BenchmarkCacheLockWorkload$' "-test.benchtime=$BenchTime" "-test.cpu=$CPUs" '-test.count=1' 2>&1 | Tee-Object -FilePath $log -Append
            if ($LASTEXITCODE -ne 0) { throw "Benchmark failed: $mode" }
        }
    }
    Write-Host "Results: $output"
} finally {
    Pop-Location
}
