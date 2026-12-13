$ErrorActionPreference = 'Stop'
Push-Location "$PSScriptRoot/../frontend"
npm install
npm run build
Pop-Location
Write-Host 'Frontend build completed. Deploy the repository root as a Databricks App.'
