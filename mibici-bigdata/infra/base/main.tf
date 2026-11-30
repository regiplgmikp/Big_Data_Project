# -----------------------------------------------------------------------------
# infra/base/main.tf
# Recursos permanentes del proyecto: bucket S3 de datos.
# Se utiliza AWS CLI para evitar la consulta de Object Lock bloqueada
# por las políticas de AWS Learner Lab.
# -----------------------------------------------------------------------------

# 1) Configuración de Terraform y proveedor AWS
terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 4.0"
    }
  }
}

# 2) Conexión con AWS
provider "aws" {
  region = "us-east-1"
}

# 3) Obtener el ID de nuestra cuenta AWS
data "aws_caller_identity" "actual" {}

# 4) Construir el nombre único del bucket
locals {
  nombre_bucket = "mibici-bigdata-${data.aws_caller_identity.actual.account_id}"
}

# 5) Crear o comprobar el bucket mediante AWS CLI
resource "terraform_data" "datos" {
  input = local.nombre_bucket

  # Ejecutar nuevamente si cambia el nombre del bucket
  triggers_replace = [local.nombre_bucket]

  provisioner "local-exec" {
    interpreter = ["PowerShell", "-NoProfile", "-Command"]

    command = <<-EOT
      $bucket = "${local.nombre_bucket}"

      # Comprobar si el bucket ya existe
      aws s3api head-bucket --bucket $bucket 2>$null

      if ($LASTEXITCODE -ne 0) {
        Write-Host "El bucket no existe. Creando bucket..."

        aws s3api create-bucket `
          --bucket $bucket `
          --region us-east-1

        if ($LASTEXITCODE -ne 0) {
          throw "No fue posible crear el bucket S3."
        }
      }
      else {
        Write-Host "El bucket ya existe. Se conservara."
      }

      # Configurar las etiquetas del proyecto
      aws s3api put-bucket-tagging `
        --bucket $bucket `
        --tagging 'TagSet=[{Key=Proyecto,Value=proyecto-final-big-data}]'

      if ($LASTEXITCODE -ne 0) {
        throw "No fue posible configurar las etiquetas."
      }

      Write-Host "Bucket S3 verificado correctamente."
    EOT
  }
}

# 6) Mostrar el nombre del bucket
output "nombre_bucket" {
  value = terraform_data.datos.output
}