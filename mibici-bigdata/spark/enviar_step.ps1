# -----------------------------------------------------------------------------
# enviar_step.ps1 — Manda pipeline_batch.py como Step de Spark al clúster EMR.
#
# Uso (PowerShell, desde la carpeta spark/):
#   .\enviar_step.ps1 -ClusterId j-XXXXXXXX -Bucket mibici-bigdata-123456789012 -Modo persistir
#   .\enviar_step.ps1 -ClusterId j-XXXXXXXX -Bucket ... -Modo transformar -Viajes viajes/viajes_0001.json
#   .\enviar_step.ps1 -ClusterId j-XXXXXXXX -Bucket ... -Modo validar
#
# El ClusterId y el Bucket los imprime "terraform apply" en infra/compute.
# -----------------------------------------------------------------------------
param(
    [Parameter(Mandatory = $true)] [string] $ClusterId,
    [Parameter(Mandatory = $true)] [string] $Bucket,
    [ValidateSet("transformar", "persistir", "validar")] [string] $Modo = "persistir",
    [string] $Viajes = "viajes/"
)

# Equivale a:
#   spark-submit --deploy-mode cluster s3://BUCKET/scripts/spark/pipeline_batch.py \
#       --modo MODO --entrada s3://BUCKET/raw --salida s3://BUCKET/processed --viajes VIAJES
$step = @(
    @{
        Type            = "Spark"
        Name            = "mibici-$Modo"
        ActionOnFailure = "CONTINUE"
        Args            = @(
            "--deploy-mode", "cluster",
            "s3://$Bucket/scripts/spark/pipeline_batch.py",
            "--modo", $Modo,
            "--entrada", "s3://$Bucket/raw",
            "--salida", "s3://$Bucket/processed",
            "--viajes", $Viajes
        )
    }
)

$archivo = Join-Path $env:TEMP "mibici_step.json"
ConvertTo-Json -InputObject $step -Depth 5 | Set-Content -Path $archivo -Encoding ascii

Write-Host "Configuración del step (cópiala al documento):"
Get-Content $archivo

aws emr add-steps --region us-east-1 --cluster-id $ClusterId --steps "file://$archivo"
