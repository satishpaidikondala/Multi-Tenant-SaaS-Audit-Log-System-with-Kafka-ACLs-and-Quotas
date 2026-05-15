# Test All APIs for Multi-Tenant Audit Log System

Write-Host "1. Testing Health Check..." -ForegroundColor Cyan
$h = Invoke-RestMethod -Uri http://localhost:8080/health -Method Get
$h | Out-String | Write-Host -ForegroundColor Green

Write-Host "2. Testing Valid Event (tenant-acme)..." -ForegroundColor Cyan
$bodyAcme = @{
    actor_id = "acme-user-1"
    action = "file_upload"
    timestamp = (Get-Date -Format 'yyyy-MM-ddTHH:mm:ssZ')
    details = @{ file = "secret.pdf" }
} | ConvertTo-Json
$r1 = Invoke-RestMethod -Uri http://localhost:8080/events -Method Post -Headers @{"X-Tenant-ID"="tenant-acme"} -ContentType "application/json" -Body $bodyAcme
$r1 | Out-String | Write-Host -ForegroundColor Green

Write-Host "3. Testing Valid Event (tenant-globex)..." -ForegroundColor Cyan
$bodyGlobex = @{
    actor_id = "globex-admin"
    action = "user_delete"
    timestamp = (Get-Date -Format 'yyyy-MM-ddTHH:mm:ssZ')
} | ConvertTo-Json
$r2 = Invoke-RestMethod -Uri http://localhost:8080/events -Method Post -Headers @{"X-Tenant-ID"="tenant-globex"} -ContentType "application/json" -Body $bodyGlobex
$r2 | Out-String | Write-Host -ForegroundColor Green

Write-Host "4. Testing Valid Event (tenant-initech)..." -ForegroundColor Cyan
$bodyInitech = @{
    actor_id = "initech-dev"
    action = "api_access"
    timestamp = (Get-Date -Format 'yyyy-MM-ddTHH:mm:ssZ')
} | ConvertTo-Json
$r3 = Invoke-RestMethod -Uri http://localhost:8080/events -Method Post -Headers @{"X-Tenant-ID"="tenant-initech"} -ContentType "application/json" -Body $bodyInitech
$r3 | Out-String | Write-Host -ForegroundColor Green

Write-Host "5. Testing Invalid Tenant (Expect 401)..." -ForegroundColor Cyan
try {
    Invoke-RestMethod -Uri http://localhost:8080/events -Method Post -Headers @{"X-Tenant-ID"="unknown-tenant"} -ContentType "application/json" -Body '{"actor_id": "malicious", "action": "hack"}'
} catch {
    Write-Host "Status Code: $($_.Exception.Response.StatusCode) (Correct)" -ForegroundColor Yellow
}

Write-Host "6. Testing Missing Tenant Header (Expect 401)..." -ForegroundColor Cyan
try {
    Invoke-RestMethod -Uri http://localhost:8080/events -Method Post -ContentType "application/json" -Body '{"actor_id": "anonymous", "action": "test"}'
} catch {
    Write-Host "Status Code: $($_.Exception.Response.StatusCode) (Correct)" -ForegroundColor Yellow
}

Write-Host "`nAPI Testing Complete." -ForegroundColor Green
